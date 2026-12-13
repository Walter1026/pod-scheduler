#!/usr/bin/env bash
# 构建 jar + 镜像并启动整套环境（Nacos / RocketMQ 5 / PostgreSQL / MinIO / scheduler×2 / manager×3 / executor-a×2 / executor-b×2）
set -euo pipefail
cd "$(dirname "$0")/.."

# 选择 JDK：优先 17/21（Spring Boot 3.2 官方支持范围），找不到就用当前 java
if [ -z "${JAVA_HOME:-}" ] || ! "${JAVA_HOME}/bin/java" -version 2>&1 | grep -qE 'version "(17|21)'; then
  for v in 21 17; do
    if candidate=$(/usr/libexec/java_home -v "$v" 2>/dev/null); then JAVA_HOME="$candidate"; break; fi
  done
  for p in /opt/homebrew/opt/openjdk@21 /opt/homebrew/opt/openjdk@17 /usr/local/opt/openjdk@21 /usr/local/opt/openjdk@17; do
    if [ -z "${JAVA_HOME:-}" ] && [ -x "$p/libexec/openjdk.jdk/Contents/Home/bin/java" ]; then
      JAVA_HOME="$p/libexec/openjdk.jdk/Contents/Home"
    fi
  done
  export JAVA_HOME
fi
echo ">>> JAVA_HOME=${JAVA_HOME:-<system java>}"

echo ">>> mvn package"
mvn -q -B -DskipTests package

echo ">>> docker compose up"
docker compose up -d --build

echo ">>> waiting for an active scheduler leader"
for i in $(seq 1 90); do
  for port in 18080 18081; do
    if curl -sf "http://localhost:${port}/scheduler/v1/leader" | grep -q '"selfActive":true'; then
      echo ">>> leader is active on port ${port}"
      curl -s "http://localhost:${port}/scheduler/v1/leader"; echo
      exit 0
    fi
  done
  sleep 2
done
echo "!!! no active leader after 180s, check: docker compose logs scheduler-1 scheduler-2" >&2
exit 1
