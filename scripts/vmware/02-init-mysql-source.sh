#!/usr/bin/env bash
set -euo pipefail

PROJECT_HOME=${PROJECT_HOME:-/home/lizzy/flink-ecommerce-realtime-warehouse}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-000000}

cd "${PROJECT_HOME}"

echo "[1/4] Check MySQL binlog settings"
mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" -N -e "SHOW VARIABLES WHERE Variable_name IN ('log_bin','binlog_format','binlog_row_image');"
LOG_BIN=$(mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" -N -e "SHOW VARIABLES LIKE 'log_bin';" | awk '{print $2}')
BINLOG_FORMAT=$(mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" -N -e "SHOW VARIABLES LIKE 'binlog_format';" | awk '{print $2}')
BINLOG_ROW_IMAGE=$(mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" -N -e "SHOW VARIABLES LIKE 'binlog_row_image';" | awk '{print $2}')
BINLOG_DO_DB=$(mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" -N -e "SHOW MASTER STATUS;" | awk '{print $3}')

if [[ "${LOG_BIN}" != "ON" || "${BINLOG_FORMAT}" != "ROW" || "${BINLOG_ROW_IMAGE}" != "FULL" ]]; then
  echo "MySQL binlog is not ready for Maxwell."
  echo "Please configure /etc/my.cnf with:"
  echo "  log-bin=mysql-bin"
  echo "  binlog-format=ROW"
  echo "  binlog-row-image=FULL"
  echo "Then restart mysqld and rerun this script."
  exit 1
fi

if [[ -n "${BINLOG_DO_DB}" && "${BINLOG_DO_DB}" != *"ecommerce"* ]]; then
  echo "MySQL binlog-do-db does not include ecommerce. Current Binlog_Do_DB=${BINLOG_DO_DB}"
  echo "Please add this line to /etc/my.cnf under [mysqld], then restart mysqld:"
  echo "  binlog-do-db=ecommerce"
  exit 1
fi

echo "[2/4] Init ecommerce source tables and dimension seed data"
mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" < infra/mysql/init.sql

echo "[3/4] Init Maxwell user"
mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" < infra/mysql/maxwell_user.sql

echo "[4/4] Check source tables"
mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" ecommerce -e "
SHOW TABLES;
SELECT COUNT(*) AS user_count FROM user_info;
SELECT COUNT(*) AS sku_count FROM sku_info;
SELECT COUNT(*) AS category_count FROM category_info;
"
