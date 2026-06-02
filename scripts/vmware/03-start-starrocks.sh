#!/usr/bin/env bash
set -euo pipefail

SR_HOME=${SR_HOME:-/opt/module/StarRocks-3.1.17-centos-amd64}
PROJECT_HOME=${PROJECT_HOME:-/home/lizzy/flink-ecommerce-realtime-warehouse}

echo "[1/5] Start StarRocks FE on hadoop102"
ssh hadoop102 "cd ${SR_HOME}/fe && bin/start_fe.sh --daemon || true"

echo "[2/5] Start StarRocks BE on hadoop103"
ssh hadoop103 "sudo -u lizzy bash -lc 'cd ${SR_HOME}/be && bin/start_be.sh --daemon || true'"

echo "[3/5] Wait for FE/BE"
sleep 25

echo "[4/5] Register BE if needed"
mysql -h hadoop102 -P 9030 -uroot -e "ALTER SYSTEM ADD BACKEND 'hadoop103:9050';" 2>/dev/null || true
mysql -h hadoop102 -P 9030 -uroot -e "SHOW BACKENDS;"

echo "[5/5] Init StarRocks ADS tables and flink user"
cd "${PROJECT_HOME}"
mysql -h hadoop102 -P 9030 -uroot < infra/starrocks/init.sql
mysql -h hadoop102 -P 9030 -uroot < infra/starrocks/flink_user.sql
