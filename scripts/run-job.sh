#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-localhost:9092}"
BEHAVIOR_TOPIC="${BEHAVIOR_TOPIC:-ods_user_behavior}"
STARROCKS_URL="${STARROCKS_URL:-jdbc:mysql://localhost:9030/ecommerce_ads?useSSL=false&serverTimezone=Asia/Shanghai}"
JDBC_USER="${JDBC_USER:-root}"
JDBC_PASSWORD="${JDBC_PASSWORD:-}"
PARALLELISM="${PARALLELISM:-2}"

mvn -DskipTests package

java -cp target/flink-ecommerce-realtime-warehouse-1.0.0.jar \
  com.resume.realtime.job.EcommerceRealtimeWarehouseJob \
  --bootstrap-servers "${BOOTSTRAP_SERVERS}" \
  --behavior-topic "${BEHAVIOR_TOPIC}" \
  --starrocks-url "${STARROCKS_URL}" \
  --jdbc-user "${JDBC_USER}" \
  --jdbc-password "${JDBC_PASSWORD}" \
  --parallelism "${PARALLELISM}"
