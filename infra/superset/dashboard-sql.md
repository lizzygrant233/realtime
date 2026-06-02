# Superset Dashboard SQL

Superset 连接 StarRocks 后，可以把以下 SQL 保存为虚拟数据集或图表查询。

StarRocks SQLAlchemy URI:

```text
mysql+pymysql://root:@starrocks:9030/ecommerce_ads
```

## 实时 GMV 趋势

```sql
SELECT
    window_start AS ds,
    channel,
    SUM(gmv) AS gmv,
    SUM(order_count) AS order_count,
    SUM(paid_user_count) AS paid_user_count
FROM ads_trade_minute
GROUP BY ds, channel
ORDER BY ds;
```

推荐图表：Time-series Line Chart。

## 实时流量 PV/UV

```sql
SELECT
    window_start AS ds,
    channel,
    page_id,
    SUM(pv) AS pv,
    SUM(uv) AS uv,
    SUM(click_count) AS click_count,
    SUM(cart_count) AS cart_count
FROM ads_traffic_minute
GROUP BY ds, channel, page_id
ORDER BY ds;
```

推荐图表：Mixed Time-series。

## 地区交易排行

```sql
SELECT
    province,
    SUM(gmv) AS gmv,
    SUM(order_count) AS order_count,
    SUM(paid_user_count) AS paid_user_count
FROM ads_trade_minute
WHERE window_start >= DATE_SUB(NOW(), INTERVAL 30 MINUTE)
GROUP BY province
ORDER BY gmv DESC
LIMIT 10;
```

推荐图表：Bar Chart。

## 渠道效果分析

```sql
SELECT
    channel,
    SUM(gmv) AS gmv,
    SUM(order_count) AS order_count,
    SUM(paid_user_count) AS paid_user_count,
    ROUND(SUM(gmv) / NULLIF(SUM(order_count), 0), 2) AS avg_order_amount
FROM ads_trade_minute
WHERE window_start >= DATE_SUB(NOW(), INTERVAL 30 MINUTE)
GROUP BY channel
ORDER BY gmv DESC;
```

推荐图表：Table 或 Bar Chart。

## 实时异常事件

```sql
SELECT
    event_time AS ds,
    alert_type,
    alert_level,
    object_id,
    description,
    metric_value
FROM ads_realtime_alert
ORDER BY event_time DESC
LIMIT 100;
```

推荐图表：Table。
