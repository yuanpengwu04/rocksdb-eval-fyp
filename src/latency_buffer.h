#pragma once
// latency_buffer.h — Per-thread latency recording buffer with spinlock
//
// Hot path (Record) uses a lightweight spinlock (atomic_flag).
// Cold path (Swap) acquires the same lock — only called by the monitor thread
// at the sampling interval, so contention is minimal.

#include <atomic>
#include <cstdint>
#include <vector>

#include <mutex>

struct LatencyBuffer {
  static constexpr size_t kNumBuckets = 1000000; // 1 million us = 1 second

  std::vector<uint32_t> buckets_;
  uint64_t count_ = 0;
  uint64_t sum_ = 0;
  uint64_t max_ = 0;

  std::atomic_flag lock_ = ATOMIC_FLAG_INIT;

  LatencyBuffer() {
    buckets_.resize(kNumBuckets, 0);
  }

  ~LatencyBuffer() {}

  void Record(uint64_t lat_us) {
    size_t idx = lat_us < kNumBuckets ? lat_us : (kNumBuckets - 1);
    while (lock_.test_and_set(std::memory_order_acquire)) {}
    buckets_[idx]++;
    count_++;
    sum_ += lat_us;
    if (lat_us > max_) max_ = lat_us;
    lock_.clear(std::memory_order_release);
  }

  struct Snapshot {
    std::vector<uint32_t> buckets;
    uint64_t count;
    uint64_t sum;
    uint64_t max;
  };

  Snapshot* Swap() {
    auto* snap = new Snapshot;
    // Pre-allocate the zero-filled vector OUTSIDE the lock.
    // After swap(), buckets_ will hold this zero vector — no resize needed.
    snap->buckets.resize(kNumBuckets, 0);
    snap->count = 0;
    snap->sum = 0;
    snap->max = 0;

    while (lock_.test_and_set(std::memory_order_acquire)) {}
    // O(1) pointer swap — buckets_ gets snap's zero vector, snap gets the data
    snap->buckets.swap(buckets_);
    std::swap(snap->count, count_);
    std::swap(snap->sum, sum_);
    std::swap(snap->max, max_);
    // No resize needed: buckets_ is already the pre-allocated zero vector from snap
    lock_.clear(std::memory_order_release);
    return snap;
  }

  // Non-copyable
  LatencyBuffer(const LatencyBuffer&) = delete;
  LatencyBuffer& operator=(const LatencyBuffer&) = delete;
};
