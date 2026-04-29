// tests.cc — Unit tests for compaction probe components
// Standalone binary, no gtest dependency. Uses assert() + printf.
//
// Build: make test
// Run:   ./test_bin

#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <unordered_map>
#include <vector>

#include "helpers.h"
#include "config.h"
#include "latency_buffer.h"
#include "generators.h"

// ============================================================
// Test utilities
// ============================================================

static int g_tests_passed = 0;
static int g_tests_failed = 0;

#define TEST_BEGIN(name) \
  do { printf("  TEST %-45s ", name); fflush(stdout); } while(0)

#define TEST_PASS() \
  do { printf("\033[32mPASS\033[0m\n"); g_tests_passed++; return; } while(0)

#define TEST_FAIL(msg) \
  do { printf("\033[31mFAIL\033[0m: %s\n", msg); g_tests_failed++; return; } while(0)

#define ASSERT_TRUE(cond, msg) \
  do { if (!(cond)) { TEST_FAIL(msg); } } while(0)

#define ASSERT_EQ(a, b, msg) \
  do { if ((a) != (b)) { TEST_FAIL(msg); } } while(0)

// ============================================================
// FormatKey tests
// ============================================================

static void test_format_key_8_lexicographic_order() {
  TEST_BEGIN("FormatKey(8): lexicographic order");
  // Keys should be in lexicographic order when IDs are increasing
  for (int64_t i = 0; i < 1000; i++) {
    std::string k1 = FormatKey(i, 8);
    std::string k2 = FormatKey(i + 1, 8);
    ASSERT_TRUE(k1 < k2, "Key order violated for key_size=8");
  }
  TEST_PASS();
}

static void test_format_key_16_lexicographic_order() {
  TEST_BEGIN("FormatKey(16): lexicographic order");
  for (int64_t i = 0; i < 1000; i++) {
    std::string k1 = FormatKey(i, 16);
    std::string k2 = FormatKey(i + 1, 16);
    ASSERT_TRUE(k1 < k2, "Key order violated for key_size=16");
  }
  TEST_PASS();
}

static void test_format_key_text_mode() {
  TEST_BEGIN("FormatKey(text): correct format");
  std::string k = FormatKey(42, 10);
  ASSERT_EQ(k.size(), (size_t)10, "Key size mismatch");
  ASSERT_EQ(k, std::string("0000000042"), "Key content mismatch");
  TEST_PASS();
}

static void test_format_key_8_size() {
  TEST_BEGIN("FormatKey(8): correct size");
  std::string k = FormatKey(12345, 8);
  ASSERT_EQ(k.size(), (size_t)8, "Key size != 8");
  TEST_PASS();
}

static void test_format_key_16_size() {
  TEST_BEGIN("FormatKey(16): correct size");
  std::string k = FormatKey(12345, 16);
  ASSERT_EQ(k.size(), (size_t)16, "Key size != 16");
  TEST_PASS();
}

// ============================================================
// GenerateKeyId tests
// ============================================================

static void test_generate_key_id_uniform() {
  TEST_BEGIN("GenerateKeyId: uniform (exp_range=0)");
  std::mt19937_64 rng(42);
  const int64_t N = 1000;
  const int samples = 100000;
  std::unordered_map<int64_t, int> counts;
  SingleHotspotExponentialGenerator gen(N, 0.0);
  for (int i = 0; i < samples; i++) {
    counts[gen.Next(rng)]++;
  }
  // With uniform distribution, no key should get > 1% of samples
  // (expected ~0.1% each)
  int max_count = 0;
  for (auto& [k, c] : counts) {
    if (c > max_count) max_count = c;
  }
  ASSERT_TRUE(max_count < samples / 10,
              "Uniform distribution: single key got >10% of samples");
  TEST_PASS();
}

static void test_generate_key_id_exponential_hotspot() {
  TEST_BEGIN("GenerateKeyId: exponential hotspot (exp_range=12)");
  std::mt19937_64 rng(42);
  const int64_t N = 100000;
  const int samples = 1000000;
  int hot_count = 0;
  const int64_t hot_threshold = N / 100;  // top 1% of key space

  SingleHotspotExponentialGenerator gen(N, 12.0);
  for (int i = 0; i < samples; i++) {
    int64_t kid = gen.Next(rng);
    ASSERT_TRUE(kid >= 0 && kid < N, "Key ID out of range");
    if (kid < hot_threshold) hot_count++;
  }

  // With exp_range=12, the top 1% of keys should get a significant
  // fraction of accesses (typically >40%)
  double hot_ratio = (double)hot_count / samples;
  ASSERT_TRUE(hot_ratio > 0.30,
              "Exponential distribution: top 1% keys got <30% of accesses");
  TEST_PASS();
}

static void test_generate_key_id_bounds() {
  TEST_BEGIN("GenerateKeyId: bounds check");
  std::mt19937_64 rng(42);
  SingleHotspotExponentialGenerator gen(100, 12.0);
  for (int i = 0; i < 100000; i++) {
    int64_t kid = gen.Next(rng);
    ASSERT_TRUE(kid >= 0 && kid < 100, "Key ID out of [0, 100)");
  }
  TEST_PASS();
}

// ============================================================
// CounterMergeOperator tests
// ============================================================

static void test_merge_operator_single() {
  TEST_BEGIN("CounterMergeOperator: single operand");
  CounterMergeOperator op;
  std::vector<rocksdb::Slice> operands = {rocksdb::Slice("5")};
  rocksdb::MergeOperator::MergeOperationInput input(
      rocksdb::Slice("key"), nullptr, operands, nullptr);
  std::string new_value;
  rocksdb::Slice existing_operand;
  rocksdb::MergeOperator::MergeOperationOutput output(new_value, existing_operand);
  bool ok = op.FullMergeV2(input, &output);
  ASSERT_TRUE(ok, "FullMergeV2 returned false");
  ASSERT_EQ(new_value, std::string("5"), "Expected '5'");
  TEST_PASS();
}

static void test_merge_operator_multiple() {
  TEST_BEGIN("CounterMergeOperator: multiple operands");
  CounterMergeOperator op;
  std::vector<rocksdb::Slice> operands = {
      rocksdb::Slice("3"), rocksdb::Slice("7"), rocksdb::Slice("10")};
  std::string existing = "100";
  rocksdb::Slice existing_slice(existing);
  rocksdb::MergeOperator::MergeOperationInput input(
      rocksdb::Slice("key"), &existing_slice, operands, nullptr);
  std::string new_value;
  rocksdb::Slice existing_operand;
  rocksdb::MergeOperator::MergeOperationOutput output(new_value, existing_operand);
  bool ok = op.FullMergeV2(input, &output);
  ASSERT_TRUE(ok, "FullMergeV2 returned false");
  ASSERT_EQ(new_value, std::string("120"), "Expected '120'");
  TEST_PASS();
}

static void test_merge_operator_invalid_input() {
  TEST_BEGIN("CounterMergeOperator: invalid input");
  CounterMergeOperator op;
  std::vector<rocksdb::Slice> operands = {
      rocksdb::Slice("abc"), rocksdb::Slice("5")};
  rocksdb::MergeOperator::MergeOperationInput input(
      rocksdb::Slice("key"), nullptr, operands, nullptr);
  std::string new_value;
  rocksdb::Slice existing_operand;
  rocksdb::MergeOperator::MergeOperationOutput output(new_value, existing_operand);
  bool ok = op.FullMergeV2(input, &output);
  ASSERT_TRUE(ok, "FullMergeV2 returned false");
  ASSERT_EQ(new_value, std::string("5"),
            "Expected '5' (invalid 'abc' should be skipped)");
  TEST_PASS();
}

// ============================================================
// LatencyBuffer tests
// ============================================================

static void test_latency_buffer_record_and_swap() {
  TEST_BEGIN("LatencyBuffer: record and swap");
  LatencyBuffer buf;
  const int N = 10000;
  for (int i = 0; i < N; i++) {
    buf.Record((uint64_t)i);
  }
  auto* collected = buf.Swap();
  ASSERT_EQ(collected->count, (uint64_t)N, "Expected N elements after swap");

  // Verify values
  for (int i = 0; i < N; i++) {
    ASSERT_EQ(collected->buckets[i], (uint32_t)1, "Value mismatch");
  }
  delete collected;

  // After swap, buffer should be empty
  auto* empty = buf.Swap();
  ASSERT_EQ(empty->count, (uint64_t)0, "Expected 0 elements after second swap");
  delete empty;
  TEST_PASS();
}

static void test_latency_buffer_multiple_swaps() {
  TEST_BEGIN("LatencyBuffer: multiple record-swap cycles");
  LatencyBuffer buf;
  for (int cycle = 0; cycle < 5; cycle++) {
    for (int i = 0; i < 100; i++) {
      buf.Record((uint64_t)(cycle * 100 + i));
    }
    auto* collected = buf.Swap();
    ASSERT_EQ(collected->count, (uint64_t)100, "Expected 100 per cycle");
    delete collected;
  }
  TEST_PASS();
}

// ============================================================
// Config validation tests
// ============================================================

static void test_config_defaults_valid() {
  TEST_BEGIN("Config: default values pass validation");
  Config cfg;
  cfg.db_path = "/tmp/test_db";  // Required field
  // This should not exit — ValidateConfig only calls exit on failure
  // We test by calling it (if it doesn't exit, it's valid)
  ValidateConfig(cfg);
  TEST_PASS();
}

// ============================================================
// Main
// ============================================================

int main() {
  printf("\n========================================\n");
  printf(" Compaction Probe — Unit Tests\n");
  printf("========================================\n\n");

  // FormatKey
  test_format_key_8_lexicographic_order();
  test_format_key_16_lexicographic_order();
  test_format_key_text_mode();
  test_format_key_8_size();
  test_format_key_16_size();

  // GenerateKeyId
  test_generate_key_id_uniform();
  test_generate_key_id_exponential_hotspot();
  test_generate_key_id_bounds();

  // CounterMergeOperator
  test_merge_operator_single();
  test_merge_operator_multiple();
  test_merge_operator_invalid_input();

  // LatencyBuffer
  test_latency_buffer_record_and_swap();
  test_latency_buffer_multiple_swaps();

  // Config
  test_config_defaults_valid();

  printf("\n========================================\n");
  printf(" Results: %d passed, %d failed\n",
         g_tests_passed, g_tests_failed);
  printf("========================================\n\n");

  return g_tests_failed > 0 ? 1 : 0;
}
