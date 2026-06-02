#!/usr/bin/env bash
set -euo pipefail

export SUPERSET_HOME=/opt/module/superset
export SUPERSET_CONFIG_PATH=/opt/module/superset/superset_config.py
export FLASK_APP='superset.app:create_app()'

FLASK_BIN=/opt/module/superset/envs/superset/bin/flask

nohup "${FLASK_BIN}" run \
  -h 0.0.0.0 \
  -p 8088 \
  --with-threads \
  > /home/lizzy/flink-ecommerce-realtime-warehouse/superset.log 2>&1 &

echo $! > /home/lizzy/flink-ecommerce-realtime-warehouse/superset.pid
