#pragma once
// listener.h — CompactionEvent struct and CompactionProbeListener

#include <cstdint>
#include <cstdio>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "rocksdb/listener.h"
#include "helpers.h"

struct CompactionEvent {
  uint64_t begin_timestamp_us;
  uint64_t end_timestamp_us;
  int base_input_level;
  int output_level;
  int num_input_files;
  int num_output_files;
  uint64_t total_input_bytes;
  uint64_t total_output_bytes;
  rocksdb::CompactionReason reason;
};

class CompactionProbeListener : public rocksdb::EventListener {
 public:
  const char* Name() const override { return "CompactionProbeListener"; }

  void OnCompactionBegin(rocksdb::DB*, const rocksdb::CompactionJobInfo& ci) override {
    std::lock_guard<std::mutex> lk(mu_);
    begin_times_[ci.job_id] = SteadyClockUs();
  }

  void OnCompactionCompleted(rocksdb::DB*, const rocksdb::CompactionJobInfo& ci) override {
    uint64_t end_ts = SteadyClockUs();
    uint64_t begin_ts = 0;
    {
      std::lock_guard<std::mutex> lk(mu_);
      auto it = begin_times_.find(ci.job_id);
      if (it != begin_times_.end()) {
        begin_ts = it->second;
        begin_times_.erase(it);
      }
    }
    CompactionEvent ev;
    ev.begin_timestamp_us = begin_ts;
    ev.end_timestamp_us = end_ts;
    ev.base_input_level = ci.base_input_level;
    ev.output_level = ci.output_level;
    ev.num_input_files = (int)ci.input_files.size();
    ev.num_output_files = (int)ci.output_files.size();
    ev.total_input_bytes = ci.stats.total_input_bytes;
    ev.total_output_bytes = ci.stats.total_output_bytes;
    ev.reason = ci.compaction_reason;

    {
      std::lock_guard<std::mutex> lk(events_mu_);
      events_.push_back(ev);
    }

    printf("[compaction] L%d -> L%d (reason: %d) files: %d->%d bytes: %lu->%lu\n",
           ev.base_input_level, ev.output_level, (int)ev.reason,
           ev.num_input_files, ev.num_output_files,
           (unsigned long)ev.total_input_bytes, (unsigned long)ev.total_output_bytes);
  }

  size_t EventCount() const {
    std::lock_guard<std::mutex> lk(events_mu_);
    return events_.size();
  }

  std::vector<CompactionEvent> CopyEvents() const {
    std::lock_guard<std::mutex> lk(events_mu_);
    return events_;
  }

 private:
  std::mutex mu_;
  std::unordered_map<int, uint64_t> begin_times_;
  mutable std::mutex events_mu_;
  std::vector<CompactionEvent> events_;
};
