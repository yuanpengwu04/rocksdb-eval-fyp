#pragma once
// core_workload.h — Centralized Event Engine and Generator logic

#include <random>
#include <chrono>
#include <thread>
#include <memory>
#include <vector>
#include <atomic>

#include "rocksdb/db.h"
#include "rocksdb/perf_context.h"

#include "config.h"
#include "operation.h"
#include "generators.h"
#include "latency_buffer.h"

using namespace rocksdb;

// ============================================================
// CoreWorkloadGenerator
// Single-thread generator for a specific worker
// ============================================================
class CoreWorkloadGenerator : public OperationGenerator {
 public:
  CoreWorkloadGenerator(const Config& cfg, int thread_id, int total_threads,
                        std::unique_ptr<KeyGenerator> read_gen,
                        std::unique_ptr<KeyGenerator> write_gen,
                        const std::atomic<int64_t>* global_drift_offset = nullptr,
                        const std::atomic<bool>* is_warmup = nullptr) 
    : cfg_(cfg), rng_(std::random_device{}() + thread_id),
      read_gen_(std::move(read_gen)), write_gen_(std::move(write_gen)),
      global_drift_offset_(global_drift_offset),
      is_warmup_(is_warmup), was_warmup_(is_warmup ? is_warmup->load() : false) {
    
    // Determine R/W/M ratio
    if (cfg.read_percent >= 0 && cfg.write_percent >= 0) {
      r_pct_ = cfg.read_percent;
      w_pct_ = cfg.write_percent;
      m_pct_ = cfg.merge_percent >= 0 ? cfg.merge_percent : 0;
    } else {
      if (cfg.workload == "readonly") { r_pct_ = 100; w_pct_ = 0; m_pct_ = 0; }
      else if (cfg.workload == "readwrite") { r_pct_ = 80; w_pct_ = 20; m_pct_ = 0; }
      else if (cfg.workload == "merge_heavy") { r_pct_ = 50; w_pct_ = 0; m_pct_ = 50; }
      else { r_pct_ = 80; w_pct_ = 20; m_pct_ = 0; } // fallback
    }

    if (cfg.open_loop && cfg.target_qps > 0) {
      // average inter-arrival time in microseconds for this thread
      double thread_qps = (double)cfg.target_qps / total_threads;
      inter_arrival_us_ = 1000000.0 / thread_qps;
      poisson_dist_ = std::exponential_distribution<double>(1.0 / inter_arrival_us_);
    } else {
      inter_arrival_us_ = 0;
    }

    next_fire_time_us_ = SteadyClockUs();
  }

  Operation NextTarget() override {
    Operation op;
    
    bool warmup = is_warmup_ && is_warmup_->load(std::memory_order_relaxed);

    if (warmup) {
      op.type = OpType::kRead;
      op.key = read_gen_->Next(rng_);
      if (global_drift_offset_) {
        int64_t drift = global_drift_offset_->load(std::memory_order_relaxed);
        if (drift > 0) op.key = (op.key + drift) % cfg_.num_keys;
      }
      op.planned_fire_time_us = 0; // Pure closed loop
      was_warmup_ = true;
      return op;
    }

    if (was_warmup_) {
      // Just transitioned out of warmup! Reset clock so we don't spam.
      next_fire_time_us_ = SteadyClockUs();
      was_warmup_ = false;
    }

    // 1. Roll operation type
    int p = std::uniform_int_distribution<int>(0, 99)(rng_);
    if (p < r_pct_) op.type = OpType::kRead;
    else if (p < r_pct_ + w_pct_) op.type = OpType::kWrite;
    else op.type = OpType::kMerge;

    // 2. Generate key
    if (op.type == OpType::kRead) {
      op.key = read_gen_->Next(rng_);
    } else {
      op.key = write_gen_->Next(rng_);
    }

    // Apply Global Drift
    if (global_drift_offset_) {
      int64_t drift = global_drift_offset_->load(std::memory_order_relaxed);
      if (drift > 0) {
        op.key = (op.key + drift) % cfg_.num_keys;
      }
    }

    // 3. Timing for Open-Loop
    if (inter_arrival_us_ > 0) {
      next_fire_time_us_ += poisson_dist_(rng_);
      op.planned_fire_time_us = next_fire_time_us_;
    } else {
      op.planned_fire_time_us = 0; // Closed loop
    }

    return op;
  }

 private:
  const Config& cfg_;
  std::mt19937_64 rng_;
  std::unique_ptr<KeyGenerator> read_gen_;
  std::unique_ptr<KeyGenerator> write_gen_;
  const std::atomic<int64_t>* global_drift_offset_;
  const std::atomic<bool>* is_warmup_;
  bool was_warmup_;
  int r_pct_, w_pct_, m_pct_;
  
  double inter_arrival_us_;
  std::exponential_distribution<double> poisson_dist_;
  uint64_t next_fire_time_us_;
};

// ============================================================
// EngineThread: The blind executor
// ============================================================
inline void EngineThread(DB* db, const Config& cfg, std::unique_ptr<OperationGenerator> gen,
                         std::atomic<bool>& stop, LatencyBuffer& read_lat_buf, 
                         LatencyBuffer& write_lat_buf, ThreadMetrics* metrics) {
  SetPerfLevel(cfg.perf_level);
  get_perf_context()->Reset();

  std::string key_buf(cfg.key_size, '\0');

  ReadOptions ropts; ropts.verify_checksums = false;
  WriteOptions wopts;
  
  std::mt19937_64 val_rng(std::random_device{}());
  std::string val(cfg.value_size, '\0');
  rocksdb::PinnableSlice pinnable_val;

  int32_t max_queuing_delays = cfg.max_queuing_delays * 1000;
  
  for (int k = 0; k < cfg.value_size; k++) val[k] = (char)(val_rng() % 256);

  uint64_t prev_hit = 0, prev_miss = 0, prev_block_bytes = 0, prev_block_time = 0;
  uint64_t prev_mutex = 0, prev_cond = 0, prev_output_files = 0;
  uint64_t prev_decompress = 0, prev_wal = 0, prev_write_delay = 0;
  auto* perf_ctx = rocksdb::get_perf_context();

  while (!stop.load(std::memory_order_relaxed)) {
    Operation op = gen->NextTarget();

    // Rate Limiting / Open-Loop waiting
    if (op.planned_fire_time_us > 0) {
      uint64_t now = SteadyClockUs();
      if (now > op.planned_fire_time_us + max_queuing_delays) {
        metrics->dropped_requests++; // Record dropped requests
        if (op.type == OpType::kRead) {
          read_lat_buf.Record(max_queuing_delays);
        } else {
          write_lat_buf.Record(max_queuing_delays);
        }
        continue; 
      }
      if (op.planned_fire_time_us > now) {
        // Not yet time to fire — sleep then spin-wait
        int64_t wait_us = op.planned_fire_time_us - now;
        if (wait_us > 100) {
          std::this_thread::sleep_for(std::chrono::microseconds(wait_us - 50));
        }
        while (SteadyClockUs() < op.planned_fire_time_us) {
          if (stop.load(std::memory_order_relaxed)) return;
        }
      }
      // else: already behind schedule — fire immediately, queuing delay
      // is naturally captured by measuring from planned_fire_time.
    }

    // Open-loop: measure from planned arrival time (includes queuing delay)
    // Closed-loop: measure from actual execution start (service time only)
    uint64_t t0 = (op.planned_fire_time_us > 0) ? op.planned_fire_time_us : SteadyClockUs();

    FormatKey(op.key, key_buf, cfg.key_size);
    rocksdb::Slice key_slice(key_buf);
    Status s;

    if (op.type == OpType::kRead) {
      s = db->Get(ropts, db->DefaultColumnFamily(), key_slice, &pinnable_val);
      read_lat_buf.Record(SteadyClockUs() - t0);
      if (!s.ok() && !s.IsNotFound()) metrics->read_errors++;
      
      uint64_t cur_hit = perf_ctx->block_cache_hit_count;
      uint64_t cur_miss = perf_ctx->block_read_count;
      uint64_t cur_bytes = perf_ctx->block_read_byte;
      uint64_t cur_time = perf_ctx->block_read_time;
      metrics->user_hits += (cur_hit - prev_hit);
      metrics->user_misses += (cur_miss - prev_miss);
      metrics->block_read_bytes += (cur_bytes - prev_block_bytes);
      metrics->block_read_time_ns += (cur_time - prev_block_time);
      prev_hit = cur_hit;
      prev_miss = cur_miss;
      prev_block_bytes = cur_bytes;
      prev_block_time = cur_time;

      // PerfContext timing fields
      uint64_t cur_mutex = perf_ctx->db_mutex_lock_nanos;
      uint64_t cur_cond = perf_ctx->db_condition_wait_nanos;
      uint64_t cur_output = perf_ctx->get_from_output_files_time;
      uint64_t cur_decomp = perf_ctx->block_decompress_time;
      metrics->db_mutex_nanos += (cur_mutex - prev_mutex);
      metrics->db_condition_wait_nanos += (cur_cond - prev_cond);
      metrics->get_from_output_files_nanos += (cur_output - prev_output_files);
      metrics->block_decompress_nanos += (cur_decomp - prev_decompress);
      prev_mutex = cur_mutex;
      prev_cond = cur_cond;
      prev_output_files = cur_output;
      prev_decompress = cur_decomp;

      pinnable_val.Reset();
    } else if (op.type == OpType::kWrite) {
      s = db->Put(wopts, key_slice, val);
      write_lat_buf.Record(SteadyClockUs() - t0);
      if (!s.ok()) metrics->write_errors++;

      // PerfContext write timing fields
      uint64_t cur_wal = perf_ctx->write_wal_time;
      uint64_t cur_wdelay = perf_ctx->write_delay_time;
      uint64_t cur_mutex = perf_ctx->db_mutex_lock_nanos;
      uint64_t cur_cond = perf_ctx->db_condition_wait_nanos;
      metrics->write_wal_nanos += (cur_wal - prev_wal);
      metrics->write_delay_nanos += (cur_wdelay - prev_write_delay);
      metrics->db_mutex_nanos += (cur_mutex - prev_mutex);
      metrics->db_condition_wait_nanos += (cur_cond - prev_cond);
      prev_wal = cur_wal;
      prev_write_delay = cur_wdelay;
      prev_mutex = cur_mutex;
      prev_cond = cur_cond;
    } else if (op.type == OpType::kMerge) {
      s = db->Merge(wopts, key_slice, "1");
      write_lat_buf.Record(SteadyClockUs() - t0);
      if (!s.ok()) metrics->write_errors++;
    }
  }
}
