#pragma once
// generators.h — Workload key distribution generators

#include <cmath>
#include <cstdint>
#include <memory>
#include <random>
#include <vector>

// ============================================================
// Abstract Key Generator Interface
// ============================================================
class KeyGenerator {
 public:
  virtual ~KeyGenerator() = default;
  virtual int64_t Next(std::mt19937_64& rng) = 0;
};

// ============================================================
// Single-Hotspot Exponential Key Generator
// ============================================================
class SingleHotspotExponentialGenerator : public KeyGenerator {
 public:
  SingleHotspotExponentialGenerator(int64_t num_keys, double exp_range)
      : num_keys_(num_keys), exp_range_(exp_range) {}

  int64_t Next(std::mt19937_64& rng) override {
    if (exp_range_ <= 0.0) {
      return std::uniform_int_distribution<int64_t>(0, num_keys_ - 1)(rng);
    }
    const uint64_t kBigInt = 1ULL << 62;
    uint64_t rand_int = rng() % kBigInt;
    long double order =
        -(long double)(rand_int) / (long double)kBigInt * exp_range_;
    int64_t key_id = (int64_t)(std::exp(order) * (long double)num_keys_);
    if (key_id >= num_keys_) key_id = num_keys_ - 1;
    if (key_id < 0) key_id = 0;
    return key_id;
  }

 private:
  int64_t num_keys_;
  double exp_range_;
};

// ============================================================
// Multi-Modal Gaussian Key Generator (Decoupled Hotspots)
// ============================================================
class MultiModalGaussianGenerator : public KeyGenerator {
 public:
  MultiModalGaussianGenerator(int64_t num_keys, std::vector<int64_t> centers,
                              double stddev)
      : num_keys_(num_keys),
        centers_(std::move(centers)),
        stddev_(stddev) {}

  int64_t Next(std::mt19937_64& rng) override {
    if (centers_.empty()) {
      return std::uniform_int_distribution<int64_t>(0, num_keys_ - 1)(rng);
    }
    // 1. 随机选定一个热点中心
    int center_idx =
        std::uniform_int_distribution<int>(0, centers_.size() - 1)(rng);
    
    // 2. 在该中心附近生成正态分布的随机数
    std::normal_distribution<double> d(centers_[center_idx], stddev_);
    int64_t key = std::round(d(rng));

    // 3. 边界截断保护
    if (key < 0) key = 0;
    if (key >= num_keys_) key = num_keys_ - 1;
    return key;
  }

 private:
  int64_t num_keys_;
  std::vector<int64_t> centers_;
  double stddev_;
};

// ============================================================
// Offset Wrapper Key Generator (For Overlap Control)
// ============================================================
class StaticOffsetKeyGenerator : public KeyGenerator {
 public:
  StaticOffsetKeyGenerator(std::unique_ptr<KeyGenerator> base_gen, 
                           int64_t num_keys, int64_t offset)
      : base_gen_(std::move(base_gen)), num_keys_(num_keys), offset_(offset) {}

  int64_t Next(std::mt19937_64& rng) override {
    int64_t base_key = base_gen_->Next(rng);
    return (base_key + offset_) % num_keys_;
  }

 private:
  std::unique_ptr<KeyGenerator> base_gen_;
  int64_t num_keys_;
  int64_t offset_;
};

// ============================================================
// Probabilistic Overlap Key Generator
// ============================================================
class ProbabilisticOverlapKeyGenerator : public KeyGenerator {
 public:
  ProbabilisticOverlapKeyGenerator(std::unique_ptr<KeyGenerator> overlap_gen,
                                   std::unique_ptr<KeyGenerator> disjoint_gen,
                                   double overlap_prob)
      : overlap_gen_(std::move(overlap_gen)),
        disjoint_gen_(std::move(disjoint_gen)),
        overlap_prob_(overlap_prob) {}

  int64_t Next(std::mt19937_64& rng) override {
    double u = std::uniform_real_distribution<double>(0.0, 1.0)(rng);
    if (u < overlap_prob_) {
      return overlap_gen_->Next(rng);
    } else {
      return disjoint_gen_->Next(rng);
    }
  }

 private:
  std::unique_ptr<KeyGenerator> overlap_gen_;
  std::unique_ptr<KeyGenerator> disjoint_gen_;
  double overlap_prob_;
};

// ============================================================
// Zipfian Key Generator (YCSB-style approximation)
// ============================================================
class ZipfianKeyGenerator : public KeyGenerator {
 public:
  ZipfianKeyGenerator(int64_t num_keys, double theta = 0.99)
      : num_keys_(num_keys), theta_(theta) {
    alpha_ = 1.0 / (1.0 - theta_);
    zetan_ = ZetaApprox(num_keys_, theta_);
    double zeta2 = 1.0 + std::pow(0.5, theta_); 
    eta_ = (1.0 - std::pow(2.0 / num_keys_, 1.0 - theta_)) / (1.0 - zeta2 / zetan_);
  }

  int64_t Next(std::mt19937_64& rng) override {
    double u = std::uniform_real_distribution<double>(0.0, 1.0)(rng);
    double uz = u * zetan_;

    if (uz < 1.0) {
      return 0;
    }
    if (uz < 1.0 + std::pow(0.5, theta_)) {
      return 1;
    }
    
    int64_t ret = (int64_t)(num_keys_ * std::pow(eta_ * u - eta_ + 1.0, alpha_));
    if (ret >= num_keys_) ret = num_keys_ - 1;
    if (ret < 0) ret = 0;
    return ret;
  }

 private:
  int64_t num_keys_;
  double theta_;
  double alpha_;
  double zetan_;
  double eta_;

  static double ZetaApprox(int64_t n, double theta) {
    // Euler-Maclaurin approximation for sum_{i=1}^{n} 1/i^theta
    // Three terms: integral + endpoint correction + first Bernoulli term
    // Error < 0.01% for n >= 1000, O(1) cost.
    double s = 1.0 - theta;
    double sum = (std::pow((double)n, s) - 1.0) / s;          // integral ∫1..n x^{-θ} dx
    sum += 0.5 * (1.0 + std::pow((double)n, -theta));         // endpoint correction
    sum += theta / 12.0 * (1.0 - std::pow((double)n, -(theta + 1.0))); // B₂ term
    return sum;
  }
};

// ============================================================
// Uniform Key Generator
// ============================================================
class UniformKeyGenerator : public KeyGenerator {
 public:
  explicit UniformKeyGenerator(int64_t num_keys) : num_keys_(num_keys) {}

  int64_t Next(std::mt19937_64& rng) override {
    return std::uniform_int_distribution<int64_t>(0, num_keys_ - 1)(rng);
  }

 private:
  int64_t num_keys_;
};

// ============================================================
// Scrambled Zipfian Key Generator (YCSB-style)
// Same skew as Zipfian, but hot keys are scattered across the
// entire key space via hash. This means hot blocks are spread
// across many SST files — compaction affects more hot blocks.
// ============================================================
class ScrambledZipfianGenerator : public KeyGenerator {
 public:
  ScrambledZipfianGenerator(int64_t num_keys, double theta = 0.99)
      : num_keys_(num_keys), inner_(num_keys, theta) {}

  int64_t Next(std::mt19937_64& rng) override {
    int64_t key = inner_.Next(rng);
    // FNV-1a hash to scatter hot keys across key space
    uint64_t h = 14695981039346656037ULL;
    h ^= (uint64_t)key;
    h *= 1099511628211ULL;
    return (int64_t)(h % (uint64_t)num_keys_);
  }

 private:
  int64_t num_keys_;
  ZipfianKeyGenerator inner_;
};
