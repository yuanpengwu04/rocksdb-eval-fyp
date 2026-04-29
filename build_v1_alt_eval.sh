#!/bin/bash
set -e

# 1. 创建一个独立的构建目录（无论里面多乱，删了这个目录就能彻底重置）
cd /home/mcy2502/wyp_workspace/eval-v1-alt
mkdir -p build
cd build

# 2. 运行 CMake 固化配置
echo "正在生成 CMake 配置..."
cmake ..

# 3. 开始编译
echo "开始 48 核极速编译..."
make -j48

echo "编译完成！库文件在 build 目录下。"