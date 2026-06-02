#!/usr/bin/env bash
set -euo pipefail

if pgrep -f '/opt/module/superset/envs/superset/bin' >/dev/null 2>&1; then
  pkill -f '/opt/module/superset/envs/superset/bin' || true
  sleep 3
fi

: > /home/lizzy/flink-ecommerce-realtime-warehouse/superset.log
chmod +x /home/lizzy/flink-ecommerce-realtime-warehouse/scripts/start-superset-vmware.sh
/home/lizzy/flink-ecommerce-realtime-warehouse/scripts/start-superset-vmware.sh

sleep 25

ps -ef | grep -i '[f]lask\|[s]uperset' || true
ss -lntp 2>/dev/null | grep 8088 || true
curl -I --max-time 10 http://localhost:8088 || true
tail -n 100 /home/lizzy/flink-ecommerce-realtime-warehouse/superset.log || true
