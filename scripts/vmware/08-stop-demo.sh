#!/usr/bin/env bash
set -euo pipefail

FLINK_HOME=${FLINK_HOME:-/opt/module/flink-1.17.0}
SR_HOME=${SR_HOME:-/opt/module/StarRocks-3.1.17-centos-amd64}
MAXWELL_HOME=${MAXWELL_HOME:-/opt/module/maxwell}

echo "[1/5] Stop simulators"
pkill -f EcommerceEventSimulator || true
pkill -f BusinessDataSimulator || true

echo "[2/5] Stop project Maxwell"
pkill -f "maxwell.*config-ecommerce.properties" || true
rm -f "${MAXWELL_HOME}/ecommerce-maxwell.pid" 2>/dev/null || true

echo "[3/5] Cancel running Flink jobs manually if needed"
"${FLINK_HOME}/bin/flink" list || true
echo "Use: ${FLINK_HOME}/bin/flink cancel <JobID>"

echo "[4/5] Stop StarRocks"
ssh hadoop103 "cd ${SR_HOME}/be && bin/stop_be.sh || true"
ssh hadoop102 "cd ${SR_HOME}/fe && bin/stop_fe.sh || true"

echo "[5/5] Kafka/ZooKeeper are not stopped by this script."
echo "Stop Kafka: /opt/module/kafka/bin/kafka-server-stop.sh on each node"
echo "Stop ZooKeeper: /opt/module/zookeeper/bin/zkServer.sh stop on each node"
