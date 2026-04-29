#pragma once
// probe_runner.h — Main benchmark loop: worker threads, drift control,
//                  progress reporting, CompactRange trigger, and result output.

#include <atomic>
#include <cinttypes>
#include <csignal>
#include <cstdio>
#include <mutex>
#include <thread>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/statistics.h"

#include "config.h"
#include "core_workload.h"
#include "csv_writer.h"
#include "db_setup.h"
#include "latency_buffer.h"
#include "monitor.h"
#include "workload_factory.h"

// ============================================================
// Signal Handling
// ============================================================

static std::atomic<bool>* g_stop_ptr = nullptr;

static void SignalHandler(int sig) {
  (void)sig;
  if (g_stop_ptr) {
    g_stop_ptr->store(true, std::memory_order_relaxed);
  }
}

// ============================================================
// ProbeRunner — orchestrates the main benchmark phase
// ============================================================

class ProbeRunner {
 public:
  ProbeRunner(DBContext& ctx, const Config& cfg,
              std::vector<LatencyBuffer*>& read_lat_bufs,
              std::vector<LatencyBuffer*>& write_lat_bufs,
              std::atomic<int64_t>& global_drift_offset)
      : ctx_(ctx), cfg_(cfg),
        read_lat_bufs_(read_lat_bufs), write_lat_bufs_(write_lat_bufs),
        global_drift_offset_(global_drift_offset),
        is_warmup_(cfg.warmup_secs > 0),
        base_hit_(0), base_miss_(0),
        n_threads_(cfg.threads),
        metrics_(cfg.threads) {}

  // Runs the full benchmark: workers + monitor + main loop + cleanup.
  void Run() {
    using namespace rocksdb;

    // Install signal handlers
    g_stop_ptr = &stop_;
    signal(SIGINT, SignalHandler);
    signal(SIGTERM, SignalHandler);

    // Launch worker threads ONCE. They run seamlessly through warmup to probe.
    std::vector<std::thread> workers;
    for (int i = 0; i < n_threads_; i++) {
      workers.emplace_back([&, i]() {
        auto gen = CreateWorkloadGenerator(cfg_, i, n_threads_, &global_drift_offset_, &is_warmup_);
        EngineThread(ctx_.get(), cfg_, std::move(gen), stop_,
                     *read_lat_bufs_[i], *write_lat_bufs_[i], &metrics_[i]);
      });
    }

    // Optional Warmup phase (workers use pure-read open loop bypass)
    if (cfg_.warmup_secs > 0) {
      printf("[probe] Warmup: %ds closed-loop cache warmup (same distribution as probe)...\n", cfg_.warmup_secs);
      for (int t = 0; t < cfg_.warmup_secs; t += 10) {
        int sleep_s = std::min(10, cfg_.warmup_secs - t);
        std::this_thread::sleep_for(std::chrono::seconds(sleep_s));
        printf("[warmup %ds] cache_usage=%zuMB occ=%zu data_hit=%lu data_miss=%lu\n",
               t + sleep_s, ctx_.block_cache->GetUsage() / (1024*1024), ctx_.block_cache->GetOccupancyCount(),
               (unsigned long)ctx_.stats->getTickerCount(BLOCK_CACHE_DATA_HIT),
               (unsigned long)ctx_.stats->getTickerCount(BLOCK_CACHE_DATA_MISS));
        if (stop_.load(std::memory_order_relaxed)) return;
      }
      is_warmup_.store(false, std::memory_order_relaxed);
      printf("[warmup done] cache_usage=%zuMB occ=%zu\n",
             ctx_.block_cache->GetUsage() / (1024*1024), ctx_.block_cache->GetOccupancyCount());
      
      // Clear latencies from warmup period before benchmark
      for (int i = 0; i < n_threads_; i++) {
        delete read_lat_bufs_[i]->Swap();
        delete write_lat_bufs_[i]->Swap();
      }
    }

    // Refresh baseline counters and base time now that warmup is fully over
    base_hit_ = ctx_.stats->getTickerCount(rocksdb::BLOCK_CACHE_DATA_HIT);
    base_miss_ = ctx_.stats->getTickerCount(rocksdb::BLOCK_CACHE_DATA_MISS);
    base_ts_ = SteadyClockUs();

    // Launch monitor
    std::thread monitor([&]() {
      MonitorThread(ctx_.get(), ctx_.stats, cfg_.sample_interval_ms, base_ts_,
                    read_lat_bufs_, write_lat_bufs_, snapshots_, snapshots_mu_,
                    stop_, base_hit_, base_miss_, metrics_);
    });



    printf("[probe] Running for %d seconds (Ctrl+C for graceful stop)...\n",
           cfg_.duration_sec);

    // Optional CompactRange trigger at t=30s
    std::thread compact_thread;
    if (cfg_.compact_range) {
      compact_thread = std::thread([&]() {
        std::this_thread::sleep_for(std::chrono::seconds(30));
        if (stop_.load(std::memory_order_relaxed)) return;
        printf("[probe] Triggering CompactRange at t=30s...\n");
        CompactRangeOptions copts;
        copts.bottommost_level_compaction = BottommostLevelCompaction::kForce;
        ctx_.get()->CompactRange(copts, nullptr, nullptr);
        printf("[probe] CompactRange finished.\n");
      });
    }

    // Main loop: progress reporting + drift control
    RunMainLoop();

    // Shutdown
    printf("[probe] Stopping...\n");
    stop_.store(true, std::memory_order_relaxed);

    for (auto& t : workers) t.join();
    if (compact_thread.joinable()) compact_thread.join();
    monitor.join();

    // Reset signal handler
    signal(SIGINT, SIG_DFL);
    signal(SIGTERM, SIG_DFL);
    g_stop_ptr = nullptr;
  }

  // Writes all result files (CSV, stats, etc.)
  void WriteResults() const {
    using namespace rocksdb;

    printf("[probe] Writing CSV files...\n");
    WriteProbeCSV(cfg_.output_dir + "/probe_data.csv", snapshots_);
    WriteEventsCSV(cfg_.output_dir + "/compaction_events.csv",
                   ctx_.listener->CopyEvents(), base_ts_);

    // Dump RocksDB stats
    std::string stats_path = cfg_.output_dir + "/db_stats.txt";
    FILE* sf = fopen(stats_path.c_str(), "w");
    if (sf) {
      std::string val;
      if (ctx_.get()->GetProperty("rocksdb.stats", &val)) {
        fprintf(sf, "%s\n", val.c_str());
      }
      if (ctx_.get()->GetProperty("rocksdb.cfstats", &val)) {
        fprintf(sf, "--- Column Family Stats ---\n%s\n", val.c_str());
      }
      if (ctx_.get()->GetProperty("rocksdb.levelstats", &val)) {
        fprintf(sf, "--- Level Stats ---\n%s\n", val.c_str());
      }

      uint64_t warm_cache_hit_global = ctx_.stats->getTickerCount(WARM_CACHE_HIT_GLOBAL);
      uint64_t warm_cache_hit_data = ctx_.stats->getTickerCount(WARM_CACHE_HIT_DATA);
      uint64_t warm_blk_cnt = ctx_.stats->getTickerCount(COMPACTION_WARM_BLOCK_COUNT);
      uint64_t total_blk_cnt = ctx_.stats->getTickerCount(COMPACTION_TOTAL_BLOCK_COUNT);
      double warm_ratio = total_blk_cnt > 0
          ? 100.0 * warm_blk_cnt / total_blk_cnt : 0.0;
      fprintf(sf, "--- Warm Compaction ---\n");
      fprintf(sf, "  Warm cache hits (global):        %" PRIu64 "\n", warm_cache_hit_global);
      fprintf(sf, "  Warm cache hits (data):        %" PRIu64 "\n", warm_cache_hit_data);
      fprintf(sf, "  Warm blocks:            %" PRIu64 "\n", warm_blk_cnt);
      fprintf(sf, "  Total compaction blocks: %" PRIu64 "\n", total_blk_cnt);
      fprintf(sf, "  Warm block ratio:       %.2f%%\n", warm_ratio);

      uint64_t total_read_errors = 0, total_write_errors = 0;
      for (const auto& m : metrics_) {
        total_read_errors += m.read_errors;
        total_write_errors += m.write_errors;
      }

      fprintf(sf, "\n--- Error Summary ---\n");
      fprintf(sf, "  Read errors:   %" PRIu64 "\n", total_read_errors);
      fprintf(sf, "  Write errors:  %" PRIu64 "\n", total_write_errors);

      printf("\n--- Warm Compaction ---\n");
      printf("  Warm cache hits (global):        %" PRIu64 "\n", warm_cache_hit_global);
      printf("  Warm cache hits (data):        %" PRIu64 "\n", warm_cache_hit_data);
      printf("  Warm blocks:            %" PRIu64 "\n", warm_blk_cnt);
      printf("  Total compaction blocks: %" PRIu64 "\n", total_blk_cnt);
      printf("  Warm block ratio:       %.2f%%\n", warm_ratio);
      printf("  Read errors:   %" PRIu64 "\n", total_read_errors);
      printf("  Write errors:  %" PRIu64 "\n", total_write_errors);

      fclose(sf);
      printf("  Wrote %s\n", stats_path.c_str());
    }
  }

 private:
  // The main progress + drift loop (extracted from the giant main())
  void RunMainLoop() {
    using namespace rocksdb;

    for (int elapsed = 0; elapsed < cfg_.duration_sec; elapsed += 10) {
      if (stop_.load(std::memory_order_relaxed)) {
        printf("[probe] Signal received, stopping early at t=%ds...\n", elapsed);
        break;
      }
      int remaining = cfg_.duration_sec - elapsed;
      int sleep_sec = remaining >= 10 ? 10 : remaining;

      for (int s = 0; s < sleep_sec; s++) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        if (stop_.load(std::memory_order_relaxed)) break;

        // Handle Drift
        if (cfg_.drift_interval_sec > 0) {
          int current_sec = elapsed + s + 1;
          if (cfg_.drift_mode == "smooth") {
            int64_t total_step = cfg_.num_keys / 100;
            if (total_step == 0) total_step = 1;
            int64_t step_per_sec = total_step / cfg_.drift_interval_sec;
            if (step_per_sec == 0) step_per_sec = 1;
            global_drift_offset_.fetch_add(step_per_sec, std::memory_order_relaxed);
          } else {
            if (current_sec % cfg_.drift_interval_sec == 0) {
              int64_t step = cfg_.num_keys / 100;
              if (step == 0) step = 1;
              global_drift_offset_.fetch_add(step, std::memory_order_relaxed);
            }
          }
        }
      }
      if (stop_.load(std::memory_order_relaxed)) {
        printf("[probe] Signal received, stopping early at t=%ds...\n",
               elapsed + sleep_sec);
        break;
      }

      PrintProgress(elapsed + sleep_sec);
    }
  }

  void PrintProgress(int elapsed_sec) const {
    using namespace rocksdb;

    uint64_t hit = ctx_.stats->getTickerCount(BLOCK_CACHE_DATA_HIT);
    uint64_t miss = ctx_.stats->getTickerCount(BLOCK_CACHE_DATA_MISS);
    uint64_t delta_hit = hit - base_hit_;
    uint64_t delta_miss = miss - base_miss_;
    double rate = (delta_hit + delta_miss) > 0
        ? (double)delta_hit / (delta_hit + delta_miss) * 100.0 : 0.0;

    uint64_t u_hit = 0, u_miss = 0;
    for (const auto& m : metrics_) {
      u_hit += m.user_hits;
      u_miss += m.user_misses;
    }
    double user_rate = (u_hit + u_miss) > 0
        ? (double)u_hit / (u_hit + u_miss) * 100.0 : 0.0;

    double last_p99 = 0, last_p999 = 0, last_avg = 0;
    {
      std::lock_guard<std::mutex> lk(snapshots_mu_);
      if (!snapshots_.empty()) {
        last_p99 = snapshots_.back().lat_p99;
        last_p999 = snapshots_.back().lat_p999;
        last_avg = snapshots_.back().lat_avg;
      }
    }

    uint64_t warm_hits_global = ctx_.stats->getTickerCount(WARM_CACHE_HIT_GLOBAL);
    uint64_t warm_hits_data = ctx_.stats->getTickerCount(WARM_CACHE_HIT_DATA);
    uint64_t warm_blocks = ctx_.stats->getTickerCount(COMPACTION_WARM_BLOCK_COUNT);
    uint64_t total_blocks = ctx_.stats->getTickerCount(COMPACTION_TOTAL_BLOCK_COUNT);
    double warm_pct = total_blocks > 0
        ? 100.0 * warm_blocks / total_blocks : 0.0;
    double warm_hit_global_pct = warm_blocks > 0
        ? 100.0 * warm_hits_global / warm_blocks : 0.0;
    double warm_hit_data_pct = warm_blocks > 0
        ? 100.0 * warm_hits_data / warm_blocks : 0.0;

    uint64_t r_err = 0, w_err = 0, dropped_requests = 0;
    for (const auto& m : metrics_) {
      r_err += m.read_errors;
      w_err += m.write_errors;
      dropped_requests += m.dropped_requests;
    }

    uint64_t pending_bytes = 0;
    ctx_.get()->GetIntProperty("rocksdb.estimate-pending-compaction-bytes", &pending_bytes);

    printf("  [%ds/%ds] hit=%llu miss=%llu rate=%.1f%% user_rate=%.1f%% p99=%.0fus p999=%.0fus avg=%.0fus "
           "compactions=%zu pending=%luMB warm_blk=%" PRIu64 "/%" PRIu64 "(%.1f%%) warm_hit_global=%" PRIu64 "/%" PRIu64 "(%.1f%%) warm_hit_data=%" PRIu64 "/%" PRIu64 "(%.1f%%)"
           " errors(r/w)=%" PRIu64 "/%" PRIu64 " dropped=%" PRIu64 "\n",
           elapsed_sec, cfg_.duration_sec,
           (unsigned long long)delta_hit, (unsigned long long)delta_miss,
           rate, user_rate, last_p99, last_p999, last_avg, ctx_.listener->EventCount(),
           pending_bytes / 1024 / 1024,
           warm_blocks, total_blocks, warm_pct,
           warm_hits_global, warm_blocks, warm_hit_global_pct, warm_hits_data, warm_blocks, warm_hit_data_pct,
           r_err, w_err, dropped_requests);
  }

  DBContext& ctx_;
  const Config& cfg_;
  std::vector<LatencyBuffer*>& read_lat_bufs_;
  std::vector<LatencyBuffer*>& write_lat_bufs_;
  std::atomic<int64_t>& global_drift_offset_;
  std::atomic<bool> is_warmup_;
  uint64_t base_hit_;
  uint64_t base_miss_;
  int n_threads_;
  uint64_t base_ts_ {0};

  std::atomic<bool> stop_{false};
  std::vector<ThreadMetrics> metrics_;
  mutable std::vector<ProbeSnapshot> snapshots_;
  mutable std::mutex snapshots_mu_;
};
