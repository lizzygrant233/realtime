#!/usr/bin/env bash
set -euo pipefail

ZK_HOME=/opt/module/zookeeper
KAFKA_HOME=/opt/module/kafka

echo "[1/4] Start ZooKeeper on hadoop102/103/104"
for host in hadoop102 hadoop103 hadoop104; do
  ssh "$host" "${ZK_HOME}/bin/zkServer.sh start"
done

echo "[2/4] Start Kafka on hadoop102/103/104"
for host in hadoop102 hadoop103 hadoop104; do
  ssh "$host" "${KAFKA_HOME}/bin/kafka-server-start.sh -daemon ${KAFKA_HOME}/config/server.properties"
done

echo "[3/4] Create Kafka topic ods_user_behavior"
"${KAFKA_HOME}/bin/kafka-topics.sh" \
  --bootstrap-server hadoop102:9092 \
  --create \
  --if-not-exists \
  --topic ods_user_behavior \
  --partitions 3 \
  --replication-factor 1

echo "[4/4] Topic status"
"${KAFKA_HOME}/bin/kafka-topics.sh" \
  --bootstrap-server hadoop102:9092 \
  --describe \
  --topic ods_user_behavior
