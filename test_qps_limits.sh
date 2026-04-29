#!/bin/bash
set -e

PROJECT_ROOT="/home/mcy2502/wyp_workspace/eval-v1-alt"
DB_PATH="/mnt/rocksdb_400g_arena"
EXP_DIR="/home/mcy2502/wyp_workspace/experiments_buffer/qps_exploratory_v1_alt_warm"
mkdir -p "$EXP_DIR"
cd "$PROJECT_ROOT"



echo "=========================================================="
echo " Starting 10-minute closed loop test for 95:5"
echo "=========================================================="
OUT="$EXP_DIR/closed_loop_80_20"
mkdir -p "$OUT"

echo "tail -f $OUT/probe.log"

./build/v1_alt_eval \
  --db="$DB_PATH" --num_keys=2000000000 --key_size=56 --value_size=200 --warm_compaction=true \
  --cache_type="hcc" --cache_size=42949672960 --threads=32 --max_background_jobs=16 --subcompactions=4 \
  --read_distribution="zipfian" --write_distribution="zipfian" --read_zipfian_theta=0.99 --write_zipfian_theta=0.99 --overlap_ratio=0 --shard_bits=7 \
  --warmup_secs=90 --duration=600 --sample_ms=1000 --no_prepopulate=true \
  --read_percent=80 --write_percent=20 \
  --workload="readwrite" --drift_interval_sec=0 \
  --open_loop=false --output_dir="$OUT" > "$OUT/probe.log" 2>&1



echo "80:20 test finished. Check logs."

# echo "=========================================================="
# echo " Starting 10-minute queue survival test for 95:5 @ 2.5M QPS"
# echo "=========================================================="
# OUT_95_5="$EXP_DIR/95_5"
# mkdir -p "$OUT_95_5"

# ./build/v1_alt_eval \
#   --db="$DB_PATH" --num_keys=1800000000 --key_size=56 --value_size=200 \
#   --cache_type="hcc" --cache_size=42949672960 --threads=64 --max_background_jobs=16 --subcompactions=4 \
#   --distribution="zipfian" --zipfian_theta=0.99 --overlap_ratio=0.3 --shard_bits=7 \
#   --warmup_secs=120 --duration=600 \
#   --read_percent=95 --write_percent=5 \
#   --workload="readwrite" --drift_interval_sec=0 \
#   --open_loop=true --target_qps=2500000 \
#   --warm_compaction=false --output_dir="$OUT_95_5" > "$OUT_95_5/probe.log" 2>&1

# echo "95:5 test finished. Check logs."
