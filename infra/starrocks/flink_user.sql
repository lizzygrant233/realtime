CREATE USER IF NOT EXISTS 'flink'@'%' IDENTIFIED BY 'flink';
GRANT ALL ON DATABASE ecommerce_ads TO USER 'flink'@'%';
GRANT SELECT, INSERT ON TABLE ecommerce_ads.ads_trade_minute TO USER 'flink'@'%';
GRANT SELECT, INSERT ON TABLE ecommerce_ads.ads_traffic_minute TO USER 'flink'@'%';
GRANT SELECT, INSERT ON TABLE ecommerce_ads.ads_realtime_alert TO USER 'flink'@'%';
GRANT SELECT, INSERT ON TABLE ecommerce_ads.ads_business_trade_minute TO USER 'flink'@'%';
SHOW DATABASES;
USE ecommerce_ads;
SHOW TABLES;
