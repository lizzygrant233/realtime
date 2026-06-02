#!/usr/bin/env bash
set -euo pipefail

MAXWELL_HOME=${MAXWELL_HOME:-/opt/module/maxwell}
KAFKA_HOME=${KAFKA_HOME:-/opt/module/kafka}
MAXWELL_TOPIC=${MAXWELL_TOPIC:-topic_db}
RESET_MAXWELL_POSITION=${RESET_MAXWELL_POSITION:-0}

echo "[1/4] Create Maxwell Kafka topic ${MAXWELL_TOPIC}"
"${KAFKA_HOME}/bin/kafka-topics.sh" \
  --bootstrap-server hadoop102:9092 \
  --create \
  --if-not-exists \
  --topic "${MAXWELL_TOPIC}" \
  --partitions 3 \
  --replication-factor 1

echo "[2/4] Prepare Maxwell project config"
cat > /tmp/ecommerce-maxwell.properties <<EOF
log_level=info
producer=kafka
kafka.bootstrap.servers=hadoop102:9092,hadoop103:9092,hadoop104:9092
kafka_topic=${MAXWELL_TOPIC}
host=localhost
user=maxwell
password=maxwell
schema_database=maxwell_ecommerce
client_id=ecommerce_realtime
jdbc_options=useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true
filter=include:ecommerce.order_info,include:ecommerce.order_detail,include:ecommerce.payment_info,include:ecommerce.coupon_use
producer_partition_by=primary_key
EOF

cp /tmp/ecommerce-maxwell.properties "${MAXWELL_HOME}/config-ecommerce.properties"

echo "[3/4] Start Maxwell if needed"
if pgrep -f "maxwell.*config-ecommerce.properties" >/dev/null 2>&1; then
  echo "Project Maxwell is already running."
  pgrep -af "maxwell.*config-ecommerce.properties"
else
  if [[ "${RESET_MAXWELL_POSITION}" == "1" ]]; then
    mysql -uroot -p000000 -e "DROP DATABASE IF EXISTS maxwell_ecommerce;"
  fi
  cd "${MAXWELL_HOME}"
  nohup bin/maxwell --config "${MAXWELL_HOME}/config-ecommerce.properties" > "${MAXWELL_HOME}/ecommerce-maxwell.log" 2>&1 &
  echo $! > "${MAXWELL_HOME}/ecommerce-maxwell.pid"
  sleep 8
fi

echo "[4/4] Maxwell status"
pgrep -af "maxwell.*config-ecommerce.properties" || true
tail -n 40 "${MAXWELL_HOME}/ecommerce-maxwell.log" || true
