-- This script documents the FlinkSQL part of the realtime warehouse.
-- The Java job in this repository implements the runnable DataStream pipeline.

CREATE TABLE ods_user_behavior (
    event_id STRING,
    user_id BIGINT,
    session_id STRING,
    event_type STRING,
    sku_id BIGINT,
    category_id BIGINT,
    page_id STRING,
    channel STRING,
    province STRING,
    device_type STRING,
    event_time BIGINT,
    trace_id STRING,
    order_id BIGINT,
    payment_id BIGINT,
    amount DECIMAL(12, 2),
    payment_status STRING,
    event_ts AS TO_TIMESTAMP_LTZ(event_time, 3),
    WATERMARK FOR event_ts AS event_ts - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'ods_user_behavior',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'flink-sql-realtime-warehouse',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE dim_user_info (
    user_id BIGINT,
    gender STRING,
    age_range STRING,
    member_level STRING,
    province STRING,
    register_time TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = 'localhost',
    'port' = '3306',
    'username' = 'root',
    'password' = 'root',
    'database-name' = 'ecommerce',
    'table-name' = 'user_info'
);

CREATE TABLE dim_sku_info (
    sku_id BIGINT,
    sku_name STRING,
    category_id BIGINT,
    brand STRING,
    price DECIMAL(12, 2),
    is_promo TINYINT,
    updated_at TIMESTAMP(3),
    PRIMARY KEY (sku_id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = 'localhost',
    'port' = '3306',
    'username' = 'root',
    'password' = 'root',
    'database-name' = 'ecommerce',
    'table-name' = 'sku_info'
);

CREATE TABLE ads_trade_minute (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    channel STRING,
    province STRING,
    gmv DECIMAL(18, 2),
    order_count BIGINT,
    paid_user_count BIGINT,
    payment_success_count BIGINT
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:mysql://localhost:9030/ecommerce_ads?useSSL=false&serverTimezone=Asia/Shanghai',
    'table-name' = 'ads_trade_minute',
    'driver' = 'com.mysql.cj.jdbc.Driver',
    'username' = 'root',
    'password' = ''
);

INSERT INTO ads_trade_minute
SELECT
    window_start,
    window_end,
    channel,
    province,
    SUM(amount) AS gmv,
    COUNT(DISTINCT order_id) AS order_count,
    COUNT(DISTINCT user_id) AS paid_user_count,
    COUNT(*) AS payment_success_count
FROM TABLE(
    TUMBLE(TABLE ods_user_behavior, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE)
)
WHERE event_type = 'pay' AND payment_status = 'success'
GROUP BY window_start, window_end, channel, province;
