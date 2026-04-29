#pragma once
// monitor.h — ProbeSnapshot struct and MonitorThread function
//
// Collects cache hit/miss, read latency, write latency, and error counters.

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/statistics.h"

#include "latency_buffer.h"

struct ProbeSnapshot {
  uint64_t relative_us;
  // cache (global — includes compaction reads)
  uint64_t data_hit;
  uint64_t data_miss;
  uint64_t delta_hit;
  uint64_t delta_miss;
  // cache (user-only — from PerfContext, excludes compaction)
  uint64_t user_hit;
  uint64_t user_miss;
  uint64_t user_delta_hit;
  uint64_t user_delta_miss;
  // read latency (microseconds)
  uint64_t ops;
  double lat_avg;
  double lat_p50;
  double lat_p99;
  double lat_p999;
  double lat_max;
  // write latency (microseconds)
  uint64_t write_ops;
  double write_lat_avg;
  double write_lat_p99;
  // error counters
  uint64_t read_errors;
  uint64_t write_errors;
  uint64_t dropped_requests;
  // warm compaction metrics (per-interval delta)
  uint64_t warm_block_delta;
  uint64_t total_block_delta;
  // compaction pressure
  uint64_t pending_compaction_bytes;
  // read amplification (user-side disk read bytes, per-interval delta)
  uint64_t read_amp_bytes_delta;
  uint64_t io_delay_ns_delta;
  // PerfContext profiling (per-interval deltas, nanoseconds)
  uint64_t db_mutex_ns_delta;
  uint64_t db_condition_wait_ns_delta;
  uint64_t get_from_output_files_ns_delta;
  uint64_t block_decompress_ns_delta;
  uint64_t write_wal_ns_delta;
  uint64_t write_delay_ns_delta;
};

// Helper: compute percentile stats from histogram snapshots
struct LatStats {
  uint64_t ops = 0;
  double avg = 0, p50 = 0, p99 = 0, p999 = 0, max = 0;
};

inline LatStats ComputeLatStats(const std::vector<LatencyBuffer::Snapshot*>& snaps) {
  LatStats s;
  size_t kNumBuckets = LatencyBuffer::kNumBuckets;
  
  uint64_t total_count = 0;
  uint64_t total_sum = 0;
  uint64_t overall_max = 0;

  for (auto* snap : snaps) {
    total_count += snap->count;
    total_sum += snap->sum;
    if (snap->max > overall_max) overall_max = snap->max;
  }

  s.ops = total_count;
  if (total_count == 0) return s;
  
  s.avg = (double)total_sum / total_count;
  s.max = overall_max;

  uint64_t target_p50 = total_count * 50 / 100;
  uint64_t target_p99 = total_count * 99 / 100;
  uint64_t target_p999 = total_count * 999 / 1000;
  
  uint64_t cumulative = 0;
  bool found_p50 = false, found_p99 = false, found_p999 = false;

  // Single-pass: merge buckets on-the-fly and compute percentiles simultaneously.
  // Avoids allocating a 4MB merged_buckets vector and double traversal.
  for (size_t i = 0; i < kNumBuckets; i++) {
    uint32_t merged = 0;
    for (auto* snap : snaps) {
      merged += snap->buckets[i];
    }
    if (merged == 0) continue;
    cumulative += merged;
    if (!found_p50 && cumulative >= target_p50) { s.p50 = i; found_p50 = true; }
    if (!found_p99 && cumulative >= target_p99) { s.p99 = i; found_p99 = true; }
    if (!found_p999 && cumulative >= target_p999) { s.p999 = i; found_p999 = true; }
    if (found_p50 && found_p99 && found_p999) break;
  }
  return s;
}


inline void MonitorThread(rocksdb::DB* db,
                          std::shared_ptr<rocksdb::Statistics> stats,
                          int interval_ms, uint64_t base_ts,
                          std::vector<LatencyBuffer*>& read_lat_bufs,
                          std::vector<LatencyBuffer*>& write_lat_bufs,
                          std::vector<ProbeSnapshot>& snapshots,
                          std::mutex& snapshots_mu,
                          std::atomic<bool>& stop,
                          uint64_t init_hit, uint64_t init_miss,
                          std::vector<ThreadMetrics>& metrics) {
  uint64_t prev_hit = init_hit, prev_miss = init_miss;
  uint64_t prev_user_hit = 0, prev_user_miss = 0;
  uint64_t prev_read_err = 0, prev_write_err = 0;
  uint64_t prev_warm_blk = 0, prev_total_blk = 0;
  uint64_t prev_block_read_bytes = 0, prev_block_read_time = 0;
  uint64_t prev_db_mutex = 0, prev_db_cond = 0, prev_output_files = 0;
  uint64_t prev_decompress = 0, prev_wal = 0, prev_write_delay = 0;
  {
    std::lock_guard<std::mutex> lk(snapshots_mu);
    snapshots.reserve(30000);
  }


  while (!stop.load(std::memory_order_relaxed)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));

    uint64_t hit = stats->getTickerCount(rocksdb::BLOCK_CACHE_DATA_HIT);
    uint64_t miss = stats->getTickerCount(rocksdb::BLOCK_CACHE_DATA_MISS);
    uint64_t u_hit = 0, u_miss = 0, r_err = 0, w_err = 0, blk_bytes = 0, blk_time = 0, dropped_requests = 0;
    for (const auto& m : metrics) {
      u_hit += m.user_hits;
      u_miss += m.user_misses;
      r_err += m.read_errors;
      w_err += m.write_errors;
      blk_bytes += m.block_read_bytes;
      blk_time += m.block_read_time_ns;
      dropped_requests += m.dropped_requests;
    }
    uint64_t db_mutex = 0, db_cond = 0, output_files = 0;
    uint64_t decompress = 0, wal = 0, write_delay = 0;
    for (const auto& m : metrics) {
      db_mutex += m.db_mutex_nanos;
      db_cond += m.db_condition_wait_nanos;
      output_files += m.get_from_output_files_nanos;
      decompress += m.block_decompress_nanos;
      wal += m.write_wal_nanos;
      write_delay += m.write_delay_nanos;
    }
    uint64_t cur_warm_hit_global = stats->getTickerCount(rocksdb::WARM_CACHE_HIT_GLOBAL);
    uint64_t cur_warm_hit_data = stats->getTickerCount(rocksdb::WARM_CACHE_HIT_DATA);
    uint64_t cur_warm_blk = stats->getTickerCount(rocksdb::COMPACTION_WARM_BLOCK_COUNT);
    uint64_t cur_total_blk = stats->getTickerCount(rocksdb::COMPACTION_TOTAL_BLOCK_COUNT);
    uint64_t now = SteadyClockUs();
    uint64_t pending_bytes = 0;
    db->GetIntProperty("rocksdb.estimate-pending-compaction-bytes", &pending_bytes);

    // Collect latencies
    std::vector<LatencyBuffer::Snapshot*> read_snaps;
    std::vector<LatencyBuffer::Snapshot*> write_snaps;
    for (auto* buf : read_lat_bufs) read_snaps.push_back(buf->Swap());
    for (auto* buf : write_lat_bufs) write_snaps.push_back(buf->Swap());

    LatStats rs = ComputeLatStats(read_snaps);
    LatStats ws = ComputeLatStats(write_snaps);

    for (auto* s : read_snaps) delete s;
    for (auto* s : write_snaps) delete s;

    ProbeSnapshot snap;
    snap.relative_us = now - base_ts;
    snap.data_hit = hit;
    snap.data_miss = miss;
    snap.delta_hit = hit - prev_hit;
    snap.delta_miss = miss - prev_miss;
    snap.user_hit = u_hit;
    snap.user_miss = u_miss;
    snap.user_delta_hit = u_hit - prev_user_hit;
    snap.user_delta_miss = u_miss - prev_user_miss;
    snap.ops = rs.ops;
    snap.lat_avg = rs.avg;
    snap.lat_p50 = rs.p50;
    snap.lat_p99 = rs.p99;
    snap.lat_p999 = rs.p999;
    snap.lat_max = rs.max;
    snap.write_ops = ws.ops;
    snap.write_lat_avg = ws.avg;
    snap.write_lat_p99 = ws.p99;
    snap.read_errors = r_err - prev_read_err;
    snap.write_errors = w_err - prev_write_err;
    snap.dropped_requests = dropped_requests;
    snap.warm_block_delta = cur_warm_blk - prev_warm_blk;
    snap.total_block_delta = cur_total_blk - prev_total_blk;
    snap.pending_compaction_bytes = pending_bytes;
    snap.read_amp_bytes_delta = blk_bytes - prev_block_read_bytes;
    snap.io_delay_ns_delta = blk_time - prev_block_read_time;
    snap.db_mutex_ns_delta = db_mutex - prev_db_mutex;
    snap.db_condition_wait_ns_delta = db_cond - prev_db_cond;
    snap.get_from_output_files_ns_delta = output_files - prev_output_files;
    snap.block_decompress_ns_delta = decompress - prev_decompress;
    snap.write_wal_ns_delta = wal - prev_wal;
    snap.write_delay_ns_delta = write_delay - prev_write_delay;

    {
      std::lock_guard<std::mutex> lk(snapshots_mu);
      snapshots.push_back(snap);
    }
    prev_hit = hit;
    prev_miss = miss;
    prev_user_hit = u_hit;
    prev_user_miss = u_miss;
    prev_read_err = r_err;
    prev_write_err = w_err;
    prev_warm_blk = cur_warm_blk;
    prev_total_blk = cur_total_blk;
    prev_block_read_bytes = blk_bytes;
    prev_block_read_time = blk_time;
    prev_db_mutex = db_mutex;
    prev_db_cond = db_cond;
    prev_output_files = output_files;
    prev_decompress = decompress;
    prev_wal = wal;
    prev_write_delay = write_delay;
  }
}
