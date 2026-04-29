#pragma once
// operation.h — Abstraction for workload operations and generatiors (Open-Loop / YCSB style)

#include <cstdint>
#include <string>

enum class OpType {
  kRead,
  kWrite,
  kMerge,
  // Add more as needed, like kScan
};

struct Operation {
  OpType type;
  int64_t key;
  uint64_t planned_fire_time_us; // Essential for Open-Loop tracking
};

// Abstract interface to generate operations
class OperationGenerator {
 public:
  virtual ~OperationGenerator() = default;

  // Wait if necessary (Rate Limiting), then generate the next operation.
  // Thread safe if it's shared, or we can use Thread-Local generators.
  // For maximum performance, we will instantiate one generator per thread
  // so no lock contention happens during generation.
  virtual Operation NextTarget() = 0;
};
