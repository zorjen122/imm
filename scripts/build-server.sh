#!/usr/bin/env bash
set -euo pipefail

# 作用：
#   配置并构建整个 server 工程，默认输出到 build/server。
#   同时开启测试目标，并导出 compile_commands.json 供 clangd 使用。
# 常用方式：
#   ./scripts/build-server.sh
# 可选环境变量：
#   BUILD_DIR 指定构建目录，CC/CXX 指定编译器，JOBS 指定并行构建数量。
#   IMM_DEPENDENCY_PREFIX 指定 install_dependency.sh 的安装位置。

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$ROOT_DIR/build/server}"

: "${CC:=gcc}"
: "${CXX:=g++}"
export CC CXX

dependency_prefix="${IMM_DEPENDENCY_PREFIX:-$HOME/.local/imm}"

cmake -S "$ROOT_DIR/server" -B "$BUILD_DIR" \
  -DCMAKE_PREFIX_PATH="$dependency_prefix" \
  -DCMAKE_C_COMPILER="$CC" \
  -DCMAKE_CXX_COMPILER="$CXX" \
  -DBUILD_TESTING=ON \
  -DCMAKE_EXPORT_COMPILE_COMMANDS=ON
cmake --build "$BUILD_DIR" -j"${JOBS:-$(nproc)}"

if [[ -f "$BUILD_DIR/compile_commands.json" ]]; then
  ln -sfn "$BUILD_DIR/compile_commands.json" "$ROOT_DIR/compile_commands.json"
fi

echo "Build complete: $BUILD_DIR"
