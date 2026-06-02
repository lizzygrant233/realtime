#!/usr/bin/env bash
set -euo pipefail

FLINK_HOME=${FLINK_HOME:-/opt/module/flink-1.17.0}
SR_HOME=${SR_HOME:-/opt/module/StarRocks-3.1.17-centos-amd64}

echo "[1/4] Stop behavior simulator"
pkill -f EcommerceEventSimulator || true

echo "[2/4] Cancel running Flink jobs manually if needed"
"${FLINK_HOME}/bin/flink" list || true
echo "Use: ${FLINK_HOME}/bin/flink cancel <JobID>"

echo "[3/4] Stop StarRocks"
ssh hadoop103 "cd ${SR_HOME}/be && bin/stop_be.sh || true"
ssh hadoop102 "cd ${SR_HOME}/fe && bin/stop_fe.sh || true"

echo "[4/4] Kafka/ZooKeeper are not stopped by this script."
echo "Stop Kafka: /opt/module/kafka/bin/kafka-server-stop.sh on each node"
echo "Stop ZooKeeper: /opt/module/zookeeper/bin/zkServer.sh stop on each node"
