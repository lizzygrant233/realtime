CREATE DATABASE IF NOT EXISTS ecommerce_ads;
USE ecommerce_ads;

CREATE TABLE IF NOT EXISTS ads_trade_minute (
    window_start DATETIME,
    window_end DATETIME,
    channel VARCHAR(32),
    province VARCHAR(32),
    gmv DECIMAL(18,2),
    order_count BIGINT,
    paid_user_count BIGINT,
    payment_success_count BIGINT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ads_traffic_minute (
    window_start DATETIME,
    window_end DATETIME,
    channel VARCHAR(32),
    page_id VARCHAR(64),
    pv BIGINT,
    uv BIGINT,
    click_count BIGINT,
    cart_count BIGINT,
    favorite_count BIGINT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ads_realtime_alert (
    alert_id VARCHAR(64),
    alert_type VARCHAR(64),
    alert_level VARCHAR(16),
    object_id VARCHAR(128),
    description VARCHAR(512),
    event_time DATETIME,
    metric_value DOUBLE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
