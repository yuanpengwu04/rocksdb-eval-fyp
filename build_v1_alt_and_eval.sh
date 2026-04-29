#!/bin/bash

set -e

cd ~/wyp_workspace/v1-alt

rm -rf ./build

./build_rocksdb.sh

cd ~/wyp_workspace/eval-v1-alt

rm -rf ./build

./build_v1_alt_eval.sh