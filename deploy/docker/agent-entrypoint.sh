#!/bin/sh
# 在 docker-compose 中模拟 K8s Downward API：POD_NAME / POD_IP / NODE_NAME 取容器自身信息
set -e
export POD_NAME="${POD_NAME:-$(hostname)}"
export POD_IP="${POD_IP:-$(hostname -i | awk '{print $1}')}"
export NODE_NAME="${NODE_NAME:-docker-node}"
mkdir -p /agent-state /data/tasks

if [ "${POD_ROLE}" = "executor" ] && [ "${START_ALGO_MOCK:-true}" = "true" ]; then
  echo "starting algo-mock (${POD_ALGORITHM}) on localhost:9000"
  ALGO_NAME="${POD_ALGORITHM}" java ${ALGO_JAVA_OPTS:--Xmx128m -XX:+UseSerialGC} -jar /app/algo-mock.jar \
    > /agent-state/algo-mock.log 2>&1 &
fi

echo "starting pod-agent: POD_NAME=${POD_NAME} POD_IP=${POD_IP} ROLE=${POD_ROLE} RESOURCE=${POD_RESOURCE} ALGORITHM=${POD_ALGORITHM}"
exec java ${JAVA_OPTS:--Xmx256m -XX:+UseSerialGC -Xss512k} -jar /app/pod-agent.jar
