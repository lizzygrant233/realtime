CREATE DATABASE IF NOT EXISTS ecommerce_ads;

USE ecommerce_ads;

CREATE TABLE IF NOT EXISTS ads_trade_minute (
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    channel VARCHAR(32) NOT NULL,
    province VARCHAR(32) NOT NULL,
    gmv DECIMAL(18, 2),
    order_count BIGINT,
    paid_user_count BIGINT,
    payment_success_count BIGINT,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
DUPLICATE KEY(window_start, window_end, channel, province)
DISTRIBUTED BY HASH(channel, province) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

CREATE TABLE IF NOT EXISTS ads_traffic_minute (
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    channel VARCHAR(32) NOT NULL,
    page_id VARCHAR(64) NOT NULL,
    pv BIGINT,
    uv BIGINT,
    click_count BIGINT,
    cart_count BIGINT,
    favorite_count BIGINT,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
DUPLICATE KEY(window_start, window_end, channel, page_id)
DISTRIBUTED BY HASH(channel, page_id) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

CREATE TABLE IF NOT EXISTS ads_realtime_alert (
    alert_id VARCHAR(64) NOT NULL,
    alert_type VARCHAR(64) NOT NULL,
    alert_level VARCHAR(16) NOT NULL,
    object_id VARCHAR(128) NOT NULL,
    description VARCHAR(512),
    event_time DATETIME NOT NULL,
    metric_value DOUBLE,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
DUPLICATE KEY(alert_id)
DISTRIBUTED BY HASH(alert_id) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

CREATE TABLE IF NOT EXISTS ads_business_trade_minute (
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    channel VARCHAR(32) NOT NULL,
    province VARCHAR(32) NOT NULL,
    gmv DECIMAL(18, 2),
    order_count BIGINT,
    paid_user_count BIGINT,
    payment_success_count BIGINT,
    coupon_used_count BIGINT,
    coupon_discount_amount DECIMAL(18, 2),
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
DUPLICATE KEY(window_start, window_end, channel, province)
DISTRIBUTED BY HASH(channel, province) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);
