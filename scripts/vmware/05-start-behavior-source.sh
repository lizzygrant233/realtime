#!/usr/bin/env bash
set -euo pipefail

PROJECT_HOME=${PROJECT_HOME:-/home/lizzy/flink-ecommerce-realtime-warehouse}
EPS=${EPS:-20}

cd "${PROJECT_HOME}"

if pgrep -f EcommerceEventSimulator >/dev/null 2>&1; then
  echo "EcommerceEventSimulator is already running."
  pgrep -af EcommerceEventSimulator
  exit 0
fi

echo "Start Kafka behavior event simulator, eps=${EPS}"
nohup java -cp flink-ecommerce-realtime-warehouse-1.0.0.jar \
  com.resume.realtime.simulator.EcommerceEventSimulator \
  --bootstrap-servers hadoop102:9092 \
  --topic ods_user_behavior \
  --eps "${EPS}" \
  > simulator.log 2>&1 &

echo $! > simulator.pid
sleep 3
cat simulator.pid
tail -n 30 simulator.log
