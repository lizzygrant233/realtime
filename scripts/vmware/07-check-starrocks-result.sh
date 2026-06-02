#!/usr/bin/env bash
set -euo pipefail

echo "[1/4] StarRocks FE/BE status"
mysql -h hadoop102 -P 9030 -uroot -e "SHOW FRONTENDS; SHOW BACKENDS;"

echo "[2/4] ADS row counts"
mysql -h hadoop102 -P 9030 -uflink -pflink ecommerce_ads -e "
SELECT COUNT(*) AS behavior_trade_rows FROM ads_trade_minute;
SELECT COUNT(*) AS behavior_traffic_rows FROM ads_traffic_minute;
SELECT COUNT(*) AS business_trade_rows FROM ads_business_trade_minute;
SELECT COUNT(*) AS alert_rows FROM ads_realtime_alert;
"

echo "[3/4] Latest business trade metrics"
mysql -h hadoop102 -P 9030 -uflink -pflink ecommerce_ads -e "
SELECT *
FROM ads_business_trade_minute
ORDER BY updated_at DESC
LIMIT 10;
"

echo "[4/4] Latest behavior metrics"
mysql -h hadoop102 -P 9030 -uflink -pflink ecommerce_ads -e "
SELECT *
FROM ads_trade_minute
ORDER BY updated_at DESC
LIMIT 5;

SELECT *
FROM ads_traffic_minute
ORDER BY updated_at DESC
LIMIT 5;
"
