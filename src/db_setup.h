#pragma once
// db_setup.h — DB initialization: options setup, open/create, initial fill

#include <cstdint>
#include <cstdio>
#include <memory>
#include <random>
#include <string>

#include "rocksdb/advanced_cache.h"
#include "rocksdb/cache.h"
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/options.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/write_batch.h"

#include "config.h"
#include "helpers.h"
#include "listener.h"

// Bundles together the DB and its associated shared objects
// so callers don't need to manage 4 separate lifetimes.
struct DBContext {
  std::unique_ptr<rocksdb::DB> db;
  std::shared_ptr<rocksdb::Cache> block_cache;
  std::shared_ptr<rocksdb::Statistics> stats;
  std::shared_ptr<CompactionProbeListener> listener;

  rocksdb::DB* get() const { return db.get(); }
};

// Opens (or creates + fills) the database according to cfg.
// On failure, prints an error and calls exit(1).
inline DBContext OpenOrCreateDB(const Config& cfg) {
  using namespace rocksdb;

  Options options;
  options.create_if_missing = true;
  auto stats = CreateDBStatistics();
  options.statistics = stats;
  options.max_subcompactions = cfg.subcompactions;
  options.max_background_jobs = cfg.max_background_jobs;
  options.report_bg_io_stats = true;

  // --- Write stall prevention for high-concurrency workloads ---
  // Default 64MB buffer with only 2 slots causes memtable-limit-stops
  // under 64-thread write loads. Increase buffer size and slot count
  // to give flush threads enough breathing room.
  options.write_buffer_size = 128 * 1024 * 1024;          // 256 MB (default: 64 MB)
  options.max_write_buffer_number = 4;                     // (default: 2)
  options.min_write_buffer_number_to_merge = 1;            // (default: 1)

  // Relax L0 triggers to tolerate temporary flush bursts
  options.level0_slowdown_writes_trigger = 32;             // (default: 20)
  options.level0_stop_writes_trigger = 64;                 // (default: 36)

  // Relax pending compaction byte limits for large DBs (314 GB)
  options.soft_pending_compaction_bytes_limit = 128ULL * 1024 * 1024 * 1024;  // 128 GB (default: 64 GB)
  options.hard_pending_compaction_bytes_limit = 256ULL * 1024 * 1024 * 1024;  // 256 GB (default: 256 GB)

  // Allocate more flush threads (HIGH priority) for faster memtable drain
  options.env->SetBackgroundThreads(cfg.max_background_jobs / 2, Env::Priority::LOW);
  options.env->SetBackgroundThreads(cfg.max_background_jobs / 2, Env::Priority::HIGH);

  if (cfg.direct_io) {
    options.use_direct_reads = true;
    options.use_direct_io_for_flush_and_compaction = true;
  }

  BlockBasedTableOptions table_opts;
  std::shared_ptr<Cache> block_cache;
  if (cfg.cache_type == "hcc") {
    HyperClockCacheOptions hcc_opts(cfg.cache_size,
                                    /*estimated_entry_charge=*/0,
                                    cfg.shard_bits);
    block_cache = hcc_opts.MakeSharedCache();
  } else {
    block_cache = NewLRUCache(cfg.cache_size, cfg.shard_bits);
  }
  table_opts.block_cache = block_cache;
  if (cfg.bloom_bits > 0) {
    table_opts.filter_policy.reset(NewBloomFilterPolicy(cfg.bloom_bits));
  }
  options.merge_operator.reset(new CounterMergeOperator());
  table_opts.prepopulate_block_cache =
      cfg.no_prepopulate
          ? BlockBasedTableOptions::PrepopulateBlockCache::kDisable
          : BlockBasedTableOptions::PrepopulateBlockCache::kFlushOnly;
  if (cfg.warm_compaction) {
    table_opts.warm_compaction_output = true;
  }
  options.table_factory.reset(NewBlockBasedTableFactory(table_opts));

  auto listener = std::make_shared<CompactionProbeListener>();
  options.listeners.push_back(listener);

  std::unique_ptr<DB> db;
  Status s = DB::Open(options, cfg.db_path, &db);
  if (!s.ok()) {
    fprintf(stderr, "Failed to open DB: %s\n", s.ToString().c_str());
    exit(1);
  }
  DB* db_ptr = db.get();

  std::string key_buf(cfg.key_size, '\0');
  rocksdb::Slice key_slice(key_buf);

  // Check if DB is empty — if so, fill it with sequential keys
  {
    auto* it = db_ptr->NewIterator(ReadOptions());
    it->SeekToFirst();
    bool is_empty = !it->Valid();
    delete it;
    if (is_empty) {
      printf("[probe] DB is empty. Filling %lld keys (fillseq)...\n",
             (long long)cfg.num_keys);
      WriteOptions wopts;
      wopts.disableWAL = true;
      std::mt19937_64 fill_rng(12345);
      std::string val(cfg.value_size, '\0');
      const int batch_size = 10000;
      for (int64_t i = 0; i < cfg.num_keys; i += batch_size) {
        WriteBatch batch;
        for (int64_t j = i; j < i + batch_size && j < cfg.num_keys; j++) {
          for (int k = 0; k < cfg.value_size; k += 8) {
            uint64_t rv = fill_rng();
            memcpy(&val[k], &rv, std::min(8, cfg.value_size - k));
          }
          FormatKey(j, key_buf, cfg.key_size);
          batch.Put(key_buf, val);
        }
        s = db_ptr->Write(wopts, &batch);
        if (!s.ok()) {
          fprintf(stderr, "Fill failed at key %lld: %s\n", (long long)i,
                  s.ToString().c_str());
          exit(1);
        }
        if (i % 5000000 == 0 && i > 0) {
          printf("  filled %lldM keys...\n", (long long)i / 1000000);
        }
      }
      printf("[probe] Fill done. Compacting to stable state...\n");
      db_ptr->CompactRange(CompactRangeOptions(), nullptr, nullptr);
      db_ptr->WaitForCompact(WaitForCompactOptions());
      printf("[probe] Compaction done.\n");
    }
  }

  printf("[probe] DB ready. cache=%p usage=%zuMB occ=%zu\n",
         (void*)block_cache.get(),
         block_cache->GetUsage() / (1024*1024),
         block_cache->GetOccupancyCount());

  return DBContext{std::move(db), block_cache, stats, listener};
}
