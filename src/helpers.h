#pragma once
// helpers.h — Common utilities: timing, key formatting, key generation, merge operator

#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <random>
#include <string>

#include "generators.h"

#include "rocksdb/merge_operator.h"
#include "rocksdb/slice.h"

using Clock = std::chrono::steady_clock;

inline uint64_t SteadyClockUs() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             Clock::now().time_since_epoch())
      .count();
}

// 返回 std::string& 方便链式调用，同时将 key_size 改为 size_t 防御负数
inline std::string& FormatKey(int64_t id, std::string& buffer, size_t key_size) {
    if (key_size == 0) {
        buffer.clear();
        return buffer;
    }

    // 核心转换：64 位整数转大端序（Big-Endian）
    uint64_t id_be = __builtin_bswap64(static_cast<uint64_t>(id));
    const char* bytes = reinterpret_cast<const char*>(&id_be);

    if (key_size == 8) {
        // [极速路径] 最核心高频场景：长度完美匹配
        buffer.assign(bytes, 8);
    } 
    else if (key_size > 8) {
        // [长度扩展] 大于 8 字节：高位（前面）补 \x00，低位（后面）放真实数据
        // 例子 (key_size=10, id=1): \x00\x00 + \x00\x00\x00\x00\x00\x00\x00\x01
        buffer.assign(key_size, '\0');
        std::memcpy(&buffer[key_size - 8], bytes, 8);
    } 
    else {
        // [长度截断] 小于 8 字节：丢弃大端序的前面几个字节（通常是无用的 0），保留后面的有效字节
        // 例子 (key_size=4, id=1): 丢弃前 4 个字节，只存最后的 \x00\x00\x00\x01
        buffer.assign(bytes + (8 - key_size), key_size);
    }

    return buffer;
}

// ============================================================
// Metrics
// ============================================================

struct alignas(64) ThreadMetrics {
  uint64_t user_hits = 0;
  uint64_t user_misses = 0;
  uint64_t read_errors = 0;
  uint64_t write_errors = 0;
  uint64_t block_read_bytes = 0;  // disk read bytes (read amplification)
  uint64_t block_read_time_ns = 0; // disk read blocking time
  uint64_t dropped_requests = 0;
  // PerfContext profiling fields (populated when perf_level >= kEnableTimeExceptForMutex)
  uint64_t db_mutex_nanos = 0;           // time waiting for db mutex
  uint64_t db_condition_wait_nanos = 0;  // time waiting on condition var (write stall)
  uint64_t get_from_output_files_nanos = 0; // SST file lookup time
  uint64_t block_decompress_nanos = 0;   // block decompression time
  uint64_t write_wal_nanos = 0;          // WAL write time
  uint64_t write_delay_nanos = 0;        // write throttle delay time
};

// ============================================================
// Merge Operator
// ============================================================

class CounterMergeOperator : public rocksdb::MergeOperator {
 public:
  bool FullMergeV2(const MergeOperationInput& merge_in,
                   MergeOperationOutput* merge_out) const override {
    int64_t result = 0;
    if (merge_in.existing_value) {
      try {
        result = std::stoll(merge_in.existing_value->ToString());
      } catch (...) {
        result = 0;
      }
    }
    for (auto& op : merge_in.operand_list) {
      try {
        result += std::stoll(op.ToString());
      } catch (...) {
      }
    }
    merge_out->new_value = std::to_string(result);
    return true;
  }
  const char* Name() const override { return "CounterMergeOperator"; }
};
