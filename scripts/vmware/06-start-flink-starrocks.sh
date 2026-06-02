#!/usr/bin/env bash
set -euo pipefail

PROJECT_HOME=${PROJECT_HOME:-/home/lizzy/flink-ecommerce-realtime-warehouse}
FLINK_HOME=${FLINK_HOME:-/opt/module/flink-1.17.0}

echo "[1/3] Start Flink cluster"
"${FLINK_HOME}/bin/start-cluster.sh" || true

echo "[2/3] Submit dual-source realtime warehouse job to StarRocks"
cd "${PROJECT_HOME}"
"${FLINK_HOME}/bin/flink" run -d \
  -c com.resume.realtime.job.EcommerceRealtimeWarehouseJob \
  flink-ecommerce-realtime-warehouse-1.0.0.jar \
  --bootstrap-servers hadoop102:9092 \
  --behavior-topic ods_user_behavior \
  --business-topic topic_db \
  --starrocks-url "jdbc:mysql://hadoop102:9030/ecommerce_ads?useSSL=false&serverTimezone=Asia/Shanghai" \
  --jdbc-user flink \
  --jdbc-password flink \
  --parallelism 1

echo "[3/3] Current Flink jobs"
"${FLINK_HOME}/bin/flink" list
