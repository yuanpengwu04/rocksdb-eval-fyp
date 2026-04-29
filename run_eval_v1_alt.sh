#!/bin/bash
set -e

PROJECT_ROOT="/home/mcy2502/wyp_workspace/eval-v1-alt"
DB_PATH="/mnt/rocksdb_400g_arena"
EXP_DIR="/home/mcy2502/wyp_workspace/experiments_buffer"
mkdir -p "$EXP_DIR"
cd "$PROJECT_ROOT"

# 定义测试的比例和 QPS 数组
R_PCT=(95 90 80 70)
W_PCT=(5 10 20 30)
TARGET_QPS=(1000000 800000 500000 300000)

# 循环 3 次，索引从 1 开始
for i in {0..0}; do

echo "=========================================================="
echo " Starting 1-hour open loop test for ${R_PCT[$i]}:${W_PCT[$i]}"
echo "=========================================================="

# 动态生成输出目录，路径为 v1alt_warm_on
OUT_DIR="$EXP_DIR/v1alt_warm_on/open_loop_${R_PCT[$i]}_${W_PCT[$i]}"
mkdir -p "$OUT_DIR"

echo "tail -f $OUT_DIR/probe.log"

# 20GB = 21474836480, 40GB = 42949672960

./build/v1_alt_eval \
  --db="$DB_PATH" --num_keys=2000000000 --key_size=56 --value_size=200 --warm_compaction=true \
  --cache_type="hcc" --cache_size=21474836480 --threads=32 --max_background_jobs=16 --subcompactions=4 \
  --read_distribution="zipfian" --write_distribution="uniform" --read_zipfian_theta=0.99 --write_zipfian_theta=0.99 --overlap_ratio=1 --shard_bits=7 \
  --warmup_secs=90 --duration=3600 --sample_ms=1000 \
  --read_percent="${R_PCT[$i]}" --write_percent="${W_PCT[$i]}" --no_prepopulate=true \
  --workload="readwrite" --drift_interval_sec=0 \
  --open_loop=true --max_queuing_delays=1000 --target_qps="${TARGET_QPS[$i]}" --output_dir="$OUT_DIR" > "$OUT_DIR/probe.log" 2>&1

# 动态打印完成日志
echo "${R_PCT[$i]}:${W_PCT[$i]} test finished. Check logs."

done


