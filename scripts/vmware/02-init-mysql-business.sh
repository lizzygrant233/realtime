#!/usr/bin/env bash
set -euo pipefail

PROJECT_HOME=${PROJECT_HOME:-/home/lizzy/flink-ecommerce-realtime-warehouse}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-000000}

cd "${PROJECT_HOME}"

echo "[1/3] Init ecommerce business database"
mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" < infra/mysql/init.sql

echo "[2/3] Init sample order/payment business data"
mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" < infra/mysql/business_seed.sql

echo "[3/3] Check business tables"
mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" ecommerce -e "
SELECT COUNT(*) AS user_count FROM user_info;
SELECT COUNT(*) AS sku_count FROM sku_info;
SELECT COUNT(*) AS order_count FROM order_info;
SELECT COUNT(*) AS payment_count FROM payment_info;
"
