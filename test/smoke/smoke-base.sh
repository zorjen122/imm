#!/usr/bin/env bash
set -euo pipefail

# 作用：
#   面向本地 Connection Gateway 拓扑的端到端 smoke 测试。
#   覆盖登录、state 路由、文本消息落库、文件上传和在线直发消息。
# 前置条件：
#   已执行 ./scripts/build-server.sh 和 ./scripts/init-mysql.sh，
#   并通过 ./scripts/run-local-services.sh --cluster 启动本地服务。
# 注意：
#   该脚本会使用测试用户 1001/1002，并创建临时上传文件。

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$ROOT_DIR/build/server}"

: "${GATE_URL:=http://127.0.0.1:18080}"
: "${MYSQL_HOST:=127.0.0.1}"
: "${MYSQL_PORT:=3306}"
: "${IMM_DB:=chatServ}"
: "${IMM_DB_USER:=zorjen}"
: "${IMM_DB_PASSWORD:=root}"
: "${IMM_REDIS_HOST:=127.0.0.1}"
: "${IMM_REDIS_PORT:=6380}"
: "${IMM_REDIS_PASSWORD:=root}"

stamp="$(date +%s)"
upload_file="imm_upload_smoke_$stamp.txt"
upload_src="/tmp/$upload_file"
upload_file_id="$(python3 -c 'import uuid; print(uuid.uuid4())')"
trap 'rm -f "$upload_src"' EXIT
printf 'file smoke %s\n' "$stamp" > "$upload_src"

GATE_URL="$GATE_URL" \
MYSQL_HOST="$MYSQL_HOST" MYSQL_PORT="$MYSQL_PORT" \
IMM_DB="$IMM_DB" IMM_DB_USER="$IMM_DB_USER" IMM_DB_PASSWORD="$IMM_DB_PASSWORD" \
IMM_REDIS_HOST="$IMM_REDIS_HOST" IMM_REDIS_PORT="$IMM_REDIS_PORT" \
IMM_REDIS_PASSWORD="$IMM_REDIS_PASSWORD" \
TEXT_PAYLOAD="hello_from_smoke_$stamp" \
ONLINE_PAYLOAD="hello_online_$stamp" \
UPLOAD_PATH="$upload_src" UPLOAD_FILE_ID="$upload_file_id" \
UPLOAD_DST="$BUILD_DIR/file/imm-files/1001/$upload_file_id" \
python3 "$ROOT_DIR/test/smoke/src/smoke_base.py"
