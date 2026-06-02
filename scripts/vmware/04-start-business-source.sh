#!/usr/bin/env bash
set -euo pipefail

PROJECT_HOME=${PROJECT_HOME:-/home/lizzy/flink-ecommerce-realtime-warehouse}
MYSQL_URL=${MYSQL_URL:-jdbc:mysql://hadoop102:3306/ecommerce?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true}
MYSQL_USER=${MYSQL_USER:-root}
MYSQL_PASSWORD=${MYSQL_PASSWORD:-000000}
TPS=${TPS:-2}

cd "${PROJECT_HOME}"

if pgrep -f BusinessDataSimulator >/dev/null 2>&1; then
  echo "BusinessDataSimulator is already running."
  pgrep -af BusinessDataSimulator
  exit 0
fi

echo "Start MySQL business data simulator, tps=${TPS}"
nohup java -cp flink-ecommerce-realtime-warehouse-1.0.0.jar \
  com.resume.realtime.simulator.BusinessDataSimulator \
  --jdbc-url "${MYSQL_URL}" \
  --jdbc-user "${MYSQL_USER}" \
  --jdbc-password "${MYSQL_PASSWORD}" \
  --tps "${TPS}" \
  > business-simulator.log 2>&1 &

echo $! > business-simulator.pid
sleep 3
cat business-simulator.pid
tail -n 30 business-simulator.log
