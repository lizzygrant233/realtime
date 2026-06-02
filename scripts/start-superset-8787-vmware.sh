#!/usr/bin/env bash
set -euo pipefail

PROJECT_HOME=/home/lizzy/flink-ecommerce-realtime-warehouse
SUPERSET_HOME=/opt/module/superset
SUPERSET_BIN=/opt/module/superset/envs/superset/bin
LOG_FILE="${PROJECT_HOME}/superset.log"

mkdir -p "${PROJECT_HOME}"
pkill -f "${SUPERSET_BIN}/flask run" 2>/dev/null || true
: > "${LOG_FILE}"

export SUPERSET_HOME
export SUPERSET_CONFIG_PATH="${SUPERSET_HOME}/superset_config.py"
export FLASK_APP="superset.app:create_app()"

nohup "${SUPERSET_BIN}/flask" run \
  -h 0.0.0.0 \
  -p 8787 \
  --with-threads \
  > "${LOG_FILE}" 2>&1 &

echo "Superset starting on http://hadoop102:8787"
echo "Log: ${LOG_FILE}"
