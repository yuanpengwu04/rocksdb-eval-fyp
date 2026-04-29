// main.cc — Compaction Probe: Block cache hit rate + read/write latency tracker
//
// Periodically snapshots RocksDB block cache hit/miss counters AND
// per-interval read/write latency percentiles. Records compaction events
// via EventListener. Outputs CSV for visualization.
// Handles SIGINT/SIGTERM for graceful shutdown.

#include <cstdio>
#include <filesystem>
#include <vector>

#include "rocksdb/statistics.h"

#include "config.h"
#include "db_setup.h"
#include "latency_buffer.h"
#include "probe_runner.h"

int main(int argc, char** argv) {
  Config cfg = ParseArgs(argc, argv);
  setbuf(stdout, nullptr);  // disable stdout buffering for redirect

  printf("============================================\n");
  printf(" Compaction Probe (Cache + Latency Mode)\n");
  printf("============================================\n");
  printf(" DB:           %s\n", cfg.db_path.c_str());
  printf(" Cache:        %llu bytes (%.0f MiB) [%s]\n",
         (unsigned long long)cfg.cache_size,
         cfg.cache_size / (1024.0 * 1024.0),
         cfg.cache_type.c_str());
  printf(" Duration:     %ds\n", cfg.duration_sec);
  printf(" Warmup:       %ds\n", cfg.warmup_secs);
  printf(" Threads:      %d\n", cfg.threads);
  printf(" Background:   %d jobs (%d low, %d high)\n",
         cfg.max_background_jobs,
         cfg.max_background_jobs * 3 / 4,
         cfg.max_background_jobs / 4);
  printf(" Read Distribution: Read=%.2f (%s) Write Distribution: Write=%.2f (%s) Overlap=%.0f%%\n",
         cfg.read_zipfian_theta, cfg.read_distribution.c_str(), cfg.write_zipfian_theta, cfg.write_distribution.c_str(), cfg.overlap_ratio * 100.0);
  printf(" Drift:        %s\n",
         cfg.drift_interval_sec > 0
             ? (cfg.drift_mode + " every " + std::to_string(cfg.drift_interval_sec) + "s").c_str()
             : "OFF");
  printf(" Warm compact: %s\n",
         cfg.warm_compaction ? "ON" : "OFF");
  printf(" Workload:     %s\n", cfg.workload.c_str());
  printf(" Sample:       every %d ms\n", cfg.sample_interval_ms);
  printf(" Output:       %s\n", cfg.output_dir.c_str());
  printf("============================================\n\n");

  std::filesystem::create_directories(cfg.output_dir);
  WriteConfigJSON(cfg, cfg.output_dir + "/config.json");

  // Open or create DB
  DBContext ctx = OpenOrCreateDB(cfg);

  int n_threads = cfg.threads;

  // Set up latency buffers
  std::vector<LatencyBuffer*> read_lat_bufs(n_threads);
  std::vector<LatencyBuffer*> write_lat_bufs(n_threads);
  for (int i = 0; i < n_threads; i++) {
    read_lat_bufs[i] = new LatencyBuffer();
    write_lat_bufs[i] = new LatencyBuffer();
  }

  std::atomic<int64_t> global_drift_offset{0};

  // Main benchmark phase (handles warmup seamlessly internally)
  ProbeRunner runner(ctx, cfg, read_lat_bufs, write_lat_bufs, global_drift_offset);
  runner.Run();
  runner.WriteResults();

  // Cleanup
  for (auto* buf : read_lat_bufs) delete buf;
  for (auto* buf : write_lat_bufs) delete buf;
  ctx.db.reset();
  printf("[probe] Done.\n");
  return 0;
}
