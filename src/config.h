#pragma once
// config.h — Configuration struct using gflags, validation, JSON write-back

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>

#include "gflags/gflags.h"

#include "rocksdb/perf_level.h"

// ============================================================
// gflags definitions
// ============================================================

DEFINE_string(db, "", "Path to RocksDB database directory (required)");
DEFINE_uint64(cache_size, 2ULL * 1024 * 1024 * 1024, "Block cache size in bytes");
DEFINE_int64(num_keys, 536870912, "Total number of keys");
DEFINE_int32(key_size, 16, "Key size in bytes (8/16/other)");
DEFINE_int32(value_size, 8, "Value size in bytes");
DEFINE_int32(duration, 300, "Test duration in seconds");
DEFINE_int32(threads, 16, "Number of reader threads");
DEFINE_bool(direct_io, true, "Enable direct I/O");
DEFINE_bool(warm_compaction, false, "Enable warm compaction output");
DEFINE_string(output_dir, "./probe_results", "Output directory for CSV/stats");
DEFINE_int32(bloom_bits, 10, "Bloom filter bits per key (0=off)");
DEFINE_int32(subcompactions, 4, "Max sub-compactions per job");
DEFINE_int32(sample_ms, 100, "Monitoring sample interval in ms");
DEFINE_int32(warmup_secs, 60, "Warmup duration in seconds");
DEFINE_bool(no_prepopulate, false, "Disable block cache prepopulate on flush");
DEFINE_bool(compact_range, false, "Trigger CompactRange at t=30s");
DEFINE_int32(max_background_jobs, 16, "Max background compaction/flush jobs");
DEFINE_int32(shard_bits, 7, "Cache shard bits");
DEFINE_double(read_exp_range, 12.0, "Exponential range for read key distribution");
DEFINE_double(write_exp_range, 7.0, "Exponential range for write key distribution");
DEFINE_double(overlap_ratio, 0.3, "Read/write key overlap ratio [0,1]");
DEFINE_string(read_distribution, "exponential", "Key distribution: 'exponential', 'zipfian', 'scrambled_zipfian', or 'uniform'");
DEFINE_string(write_distribution, "exponential", "Key distribution: 'exponential', 'zipfian', 'scrambled_zipfian', or 'uniform'");
DEFINE_double(read_zipfian_theta, 0.99, "Zipfian theta skew parameter [0, 0.999]");
DEFINE_double(write_zipfian_theta, 0.99, "Zipfian theta skew parameter [0, 0.999]");
DEFINE_string(cache_type, "lru", "Cache type: 'lru' or 'hcc' (HyperClockCache)");
DEFINE_int32(drift_interval_sec, 0, "Hot-spot sudden drift interval in seconds (0=disabled)");
DEFINE_string(drift_mode, "sudden", "Drift mode: 'sudden' or 'smooth'");
DEFINE_string(workload, "readwrite", "Workload type: readwrite, readonly, merge_heavy, burst_write");

DEFINE_bool(open_loop, false, "Enable open-loop rate limiting");
DEFINE_int64(target_qps, 0, "Target global QPS for open-loop (0 = max)");
DEFINE_int32(max_queuing_delays, 0, "Maximum queuing delays for open-loop in milliseconds (0 = max)");
DEFINE_int32(read_percent, -1, "Read percent (overrides workload presets if >= 0)");
DEFINE_int32(write_percent, -1, "Put percent");
DEFINE_int32(merge_percent, -1, "Merge percent");
DEFINE_int32(perf_level, 0, "PerfContext level: 0=count, 1=time_except_mutex, 2=time");

// ============================================================
// gflags validators
// ============================================================

static bool ValidatePositive32(const char* name, int32_t val) {
  if (val > 0) return true;
  fprintf(stderr, "Config error: --%s must be > 0 (got %d)\n", name, val);
  return false;
}
static bool ValidateNonNeg32(const char* name, int32_t val) {
  if (val >= 0) return true;
  fprintf(stderr, "Config error: --%s must be >= 0 (got %d)\n", name, val);
  return false;
}
static bool ValidateOverlap(const char* name, double val) {
  if (val >= 0.0 && val <= 1.0) return true;
  fprintf(stderr, "Config error: --%s must be in [0.0, 1.0] (got %f)\n", name, val);
  return false;
}

DEFINE_validator(value_size, ValidatePositive32);
DEFINE_validator(key_size, ValidatePositive32);
DEFINE_validator(threads, ValidatePositive32);
DEFINE_validator(duration, ValidatePositive32);
DEFINE_validator(sample_ms, ValidatePositive32);
DEFINE_validator(max_background_jobs, ValidatePositive32);
DEFINE_validator(warmup_secs, ValidateNonNeg32);
DEFINE_validator(overlap_ratio, ValidateOverlap);

// ============================================================
// Config struct — populated from gflags after ParseCommandLineFlags
// ============================================================

struct Config {
  std::string db_path;
  uint64_t cache_size;
  int64_t num_keys;
  int key_size;
  int value_size;
  int duration_sec;
  int threads;
  bool direct_io;
  bool warm_compaction;
  std::string output_dir;
  int bloom_bits;
  int subcompactions;
  int sample_interval_ms;
  int warmup_secs;
  bool no_prepopulate;
  bool compact_range;
  int max_background_jobs;
  int shard_bits;
  double read_exp_range;
  double write_exp_range;
  double overlap_ratio;
  std::string read_distribution;
  std::string write_distribution;
  double read_zipfian_theta;
  double write_zipfian_theta;
  std::string cache_type;  // "lru" or "hcc"
  int drift_interval_sec;
  std::string drift_mode;  // "sudden" or "smooth"
  std::string workload;    // "readwrite", "readonly", "merge_heavy", "burst_write"
  bool open_loop;
  int64_t target_qps;
  int32_t max_queuing_delays;
  int read_percent;
  int write_percent;
  int merge_percent;
  rocksdb::PerfLevel perf_level;
};

inline Config ParseArgs(int argc, char** argv) {
  gflags::SetUsageMessage("Compaction Probe: Block cache hit rate + latency tracker\n"
                          "  Usage: probe_bin --db=<path> [options]");
  gflags::ParseCommandLineFlags(&argc, &argv, true);

  if (FLAGS_db.empty()) {
    fprintf(stderr, "Error: --db=<path> is required.\n");
    gflags::ShowUsageWithFlagsRestrict(argv[0], "config.h");
    exit(1);
  }
  if (FLAGS_num_keys <= 0) {
    fprintf(stderr, "Config error: --num_keys must be > 0\n");
    exit(1);
  }
  if (FLAGS_cache_size == 0) {
    fprintf(stderr, "Config error: --cache_size must be > 0\n");
    exit(1);
  }

  Config cfg;
  cfg.db_path = FLAGS_db;
  cfg.cache_size = FLAGS_cache_size;
  cfg.num_keys = FLAGS_num_keys;
  cfg.key_size = FLAGS_key_size;
  cfg.value_size = FLAGS_value_size;
  cfg.duration_sec = FLAGS_duration;
  cfg.threads = FLAGS_threads;
  cfg.direct_io = FLAGS_direct_io;
  cfg.warm_compaction = FLAGS_warm_compaction;
  cfg.output_dir = FLAGS_output_dir;
  cfg.bloom_bits = FLAGS_bloom_bits;
  cfg.subcompactions = FLAGS_subcompactions;
  cfg.sample_interval_ms = FLAGS_sample_ms;
  cfg.warmup_secs = FLAGS_warmup_secs;
  cfg.no_prepopulate = FLAGS_no_prepopulate;
  cfg.compact_range = FLAGS_compact_range;
  cfg.max_background_jobs = FLAGS_max_background_jobs;
  cfg.shard_bits = FLAGS_shard_bits;
  cfg.read_exp_range = FLAGS_read_exp_range;
  cfg.write_exp_range = FLAGS_write_exp_range;
  cfg.overlap_ratio = FLAGS_overlap_ratio;
  cfg.read_distribution = FLAGS_read_distribution;
  cfg.write_distribution = FLAGS_write_distribution;
  cfg.read_zipfian_theta = FLAGS_read_zipfian_theta;
  cfg.write_zipfian_theta = FLAGS_write_zipfian_theta;
  cfg.cache_type = FLAGS_cache_type;
  cfg.drift_interval_sec = FLAGS_drift_interval_sec;
  cfg.drift_mode = FLAGS_drift_mode;
  cfg.workload = FLAGS_workload;
  cfg.open_loop = FLAGS_open_loop;
  cfg.target_qps = FLAGS_target_qps;
  cfg.max_queuing_delays = FLAGS_max_queuing_delays;
  cfg.read_percent = FLAGS_read_percent;
  cfg.write_percent = FLAGS_write_percent;
  cfg.merge_percent = FLAGS_merge_percent;

  // Map integer flag to PerfLevel enum
  switch (FLAGS_perf_level) {
    case 1:  cfg.perf_level = rocksdb::PerfLevel::kEnableTimeExceptForMutex; break;
    case 2:  cfg.perf_level = rocksdb::PerfLevel::kEnableTime; break;
    default: cfg.perf_level = rocksdb::PerfLevel::kEnableCount; break;
  }

  if (cfg.cache_type != "lru" && cfg.cache_type != "hcc") {
    fprintf(stderr, "Error: --cache_type must be 'lru' or 'hcc' (got '%s')\n",
            cfg.cache_type.c_str());
    exit(1);
  }
  if (cfg.read_distribution != "exponential" && cfg.read_distribution != "zipfian" &&
      cfg.read_distribution != "scrambled_zipfian" && cfg.read_distribution != "uniform") {
    fprintf(stderr, "Error: --read_distribution must be 'exponential', 'zipfian', 'scrambled_zipfian', or 'uniform' (got '%s')\n",
            cfg.read_distribution.c_str());
    exit(1);
  }
  if (cfg.write_distribution != "exponential" && cfg.write_distribution != "zipfian" &&
      cfg.write_distribution != "scrambled_zipfian" && cfg.write_distribution != "uniform") {
    fprintf(stderr, "Error: --write_distribution must be 'exponential', 'zipfian', 'scrambled_zipfian', or 'uniform' (got '%s')\n",
            cfg.write_distribution.c_str());
    exit(1);
  }
  if (cfg.drift_mode != "sudden" && cfg.drift_mode != "smooth") {
    fprintf(stderr, "Error: --drift_mode must be 'sudden' or 'smooth' (got '%s')\n",
            cfg.drift_mode.c_str());
    exit(1);
  }
  return cfg;
}

// Kept for backward compat with tests
inline void ValidateConfig(const Config&) {}

// Write full config to JSON for experiment reproducibility
inline void WriteConfigJSON(const Config& cfg, const std::string& path) {
  FILE* f = fopen(path.c_str(), "w");
  if (!f) { perror("fopen config.json"); return; }
  fprintf(f, "{\n");
  fprintf(f, "  \"db_path\": \"%s\",\n", cfg.db_path.c_str());
  fprintf(f, "  \"cache_size\": %llu,\n", (unsigned long long)cfg.cache_size);
  fprintf(f, "  \"num_keys\": %lld,\n", (long long)cfg.num_keys);
  fprintf(f, "  \"key_size\": %d,\n", cfg.key_size);
  fprintf(f, "  \"value_size\": %d,\n", cfg.value_size);
  fprintf(f, "  \"duration_sec\": %d,\n", cfg.duration_sec);
  fprintf(f, "  \"threads\": %d,\n", cfg.threads);
  fprintf(f, "  \"direct_io\": %s,\n", cfg.direct_io ? "true" : "false");
  fprintf(f, "  \"warm_compaction\": %s,\n", cfg.warm_compaction ? "true" : "false");
  fprintf(f, "  \"output_dir\": \"%s\",\n", cfg.output_dir.c_str());
  fprintf(f, "  \"bloom_bits\": %d,\n", cfg.bloom_bits);
  fprintf(f, "  \"subcompactions\": %d,\n", cfg.subcompactions);
  fprintf(f, "  \"sample_interval_ms\": %d,\n", cfg.sample_interval_ms);
  fprintf(f, "  \"warmup_secs\": %d,\n", cfg.warmup_secs);
  fprintf(f, "  \"no_prepopulate\": %s,\n", cfg.no_prepopulate ? "true" : "false");
  fprintf(f, "  \"compact_range\": %s,\n", cfg.compact_range ? "true" : "false");
  fprintf(f, "  \"max_background_jobs\": %d,\n", cfg.max_background_jobs);
  fprintf(f, "  \"shard_bits\": %d,\n", cfg.shard_bits);
  fprintf(f, "  \"read_exp_range\": %.2f,\n", cfg.read_exp_range);
  fprintf(f, "  \"write_exp_range\": %.2f,\n", cfg.write_exp_range);
  fprintf(f, "  \"overlap_ratio\": %.4f,\n", cfg.overlap_ratio);
  fprintf(f, "  \"read_distribution\": \"%s\",\n", cfg.read_distribution.c_str());
  fprintf(f, "  \"write_distribution\": \"%s\",\n", cfg.write_distribution.c_str());
  fprintf(f, "  \"read_zipfian_theta\": %.4f,\n", cfg.read_zipfian_theta);
  fprintf(f, "  \"write_zipfian_theta\": %.4f,\n", cfg.write_zipfian_theta);
  fprintf(f, "  \"cache_type\": \"%s\",\n", cfg.cache_type.c_str());
  fprintf(f, "  \"drift_interval_sec\": %d,\n", cfg.drift_interval_sec);
  fprintf(f, "  \"drift_mode\": \"%s\",\n", cfg.drift_mode.c_str());
  fprintf(f, "  \"workload\": \"%s\",\n", cfg.workload.c_str());
  fprintf(f, "  \"open_loop\": %s,\n", cfg.open_loop ? "true" : "false");
  fprintf(f, "  \"target_qps\": %lld,\n", (long long)cfg.target_qps);
  fprintf(f, "  \"read_percent\": %d,\n", cfg.read_percent);
  fprintf(f, "  \"max_queuing_delays\": %d,\n", cfg.max_queuing_delays);
  fprintf(f, "  \"write_percent\": %d,\n", cfg.write_percent);
  fprintf(f, "  \"merge_percent\": %d\n", cfg.merge_percent);
  fprintf(f, "}\n");
  fclose(f);
  printf("  Wrote %s\n", path.c_str());
}
