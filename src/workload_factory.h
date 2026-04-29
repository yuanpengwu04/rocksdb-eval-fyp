#pragma once
// workload_factory.h — Factory function to create CoreWorkloadGenerator
// Eliminates code duplication between warmup and main run phases.

#include <memory>
#include <atomic>

#include "config.h"
#include "generators.h"
#include "core_workload.h"

// Creates a fully-configured CoreWorkloadGenerator for one thread.
// Used by both warmup and main execution phases instead of copy-pasting
// the generator construction logic.
inline std::unique_ptr<CoreWorkloadGenerator> CreateWorkloadGenerator(
    const Config& cfg, int thread_id, int total_threads,
    const std::atomic<int64_t>* global_drift_offset,
    const std::atomic<bool>* is_warmup = nullptr) {
  int64_t hot_size = cfg.num_keys / 100;
  if (hot_size == 0) hot_size = 1;

  std::unique_ptr<KeyGenerator> read_gen;
  std::unique_ptr<KeyGenerator> base_write_gen;

  if (cfg.read_distribution == "zipfian") {
    read_gen = std::make_unique<ZipfianKeyGenerator>(cfg.num_keys, cfg.read_zipfian_theta);
    base_write_gen = std::make_unique<ZipfianKeyGenerator>(cfg.num_keys, cfg.read_zipfian_theta);
  } else if (cfg.read_distribution == "scrambled_zipfian") {
    read_gen = std::make_unique<ScrambledZipfianGenerator>(cfg.num_keys, cfg.read_zipfian_theta);
    base_write_gen = std::make_unique<ScrambledZipfianGenerator>(cfg.num_keys, cfg.read_zipfian_theta);
  } else if (cfg.read_distribution == "uniform") {
    read_gen = std::make_unique<UniformKeyGenerator>(cfg.num_keys);
    base_write_gen = std::make_unique<UniformKeyGenerator>(cfg.num_keys);
  } else {
    read_gen = std::make_unique<SingleHotspotExponentialGenerator>(
        cfg.num_keys, cfg.read_exp_range);
    base_write_gen = std::make_unique<SingleHotspotExponentialGenerator>(
        cfg.num_keys, cfg.write_exp_range);
  }

  std::unique_ptr<KeyGenerator> exact_write_gen;
  if (cfg.write_distribution == "zipfian") {
    exact_write_gen = std::make_unique<ZipfianKeyGenerator>(cfg.num_keys, cfg.write_zipfian_theta);
  } else if (cfg.write_distribution == "scrambled_zipfian") {
    exact_write_gen = std::make_unique<ScrambledZipfianGenerator>(cfg.num_keys, cfg.write_zipfian_theta);
  } else if (cfg.write_distribution == "uniform") {
    exact_write_gen = std::make_unique<UniformKeyGenerator>(cfg.num_keys);
  } else {
    exact_write_gen = std::make_unique<SingleHotspotExponentialGenerator>(
        cfg.num_keys, cfg.read_exp_range);
  }


  auto write_gen = std::make_unique<ProbabilisticOverlapKeyGenerator>(
      std::move(base_write_gen), std::move(exact_write_gen), cfg.overlap_ratio);

  return std::make_unique<CoreWorkloadGenerator>(
      cfg, thread_id, total_threads,
      std::move(read_gen), std::move(write_gen), global_drift_offset, is_warmup);
}
