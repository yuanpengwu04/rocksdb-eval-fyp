# 1. 设置 CMake 最低版本要求
cmake_minimum_required(VERSION 3.10)

# 2. 定义你的项目名称和使用的语言
project(eval-v1-alt LANGUAGES CXX)

# 3. 强制使用 C++20 标准 (与 RocksDB 编译环境保持一致)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# 4. 开启最高级别的编译器优化，榨干 CPU 性能
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O3 -march=native -fno-rtti")

set(CMAKE_CURRENT_SOURCE_DIR, /wyp_workspace/eval-v1-alt)

# 5. 告诉 CMake 你的 RocksDB 头文件在哪里
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../v1-alt/include)

# 6. 告诉 CMake 你的 RocksDB 静态库 (librocksdb.a) 在哪个目录
link_directories(${CMAKE_CURRENT_SOURCE_DIR}/../v1-alt/build)

# 7. 定义你要编译出的可执行文件名称 (my_engine) 以及它的源代码 (main.cc)
add_executable(v1_alt_eval ${CMAKE_CURRENT_SOURCE_DIR}/src/main.cc)

# 8. 为可执行文件链接所有必须的库
# 注意顺序：静态库放在前面，基础系统库放在后面
target_link_libraries(v1_alt_eval
    # 核心引擎静态库
    /home/mcy2502/wyp_workspace/v1-alt/build/librocksdb.a
    gflags

    # 高性能内存分配器
    tcmalloc

    # 压缩算法库 (与你在 RocksDB 编译时开启的保持一致)
    zstd
    snappy
    z
    bz2

    # 系统底层库 (多线程、实时库、动态加载等，静态链接 RocksDB 必须带上这些)
    pthread
    rt
    dl
    numa
    tbb
)
