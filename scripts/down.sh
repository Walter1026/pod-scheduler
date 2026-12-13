#!/usr/bin/env bash
# 停止并删除容器；加 -v 同时删除数据卷（数据库、MinIO、共享磁盘）
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose down "$@"
