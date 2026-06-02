#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-localhost:9092}"
TOPIC="${TOPIC:-ods_user_behavior}"
EVENTS_PER_SECOND="${EVENTS_PER_SECOND:-30}"

mvn -DskipTests package

java -cp target/flink-ecommerce-realtime-warehouse-1.0.0.jar \
  com.resume.realtime.simulator.EcommerceEventSimulator \
  --bootstrap-servers "${BOOTSTRAP_SERVERS}" \
  --topic "${TOPIC}" \
  --eps "${EVENTS_PER_SECOND}"
