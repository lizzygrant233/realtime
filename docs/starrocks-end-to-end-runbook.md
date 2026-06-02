# VMware: Kafka + Maxwell -> Flink -> StarRocks 双实时源全流程

本文档用于在 `hadoop102/hadoop103/hadoop104` 上跑通当前项目的双实时源链路：

```text
行为实时源:
EcommerceEventSimulator -> Kafka ods_user_behavior -> Flink -> StarRocks

业务实时源:
BusinessDataSimulator -> MySQL ecommerce -> Maxwell binlog -> Kafka topic_db -> Flink -> StarRocks
```

StarRocks 结果来源：

```text
ads_trade_minute / ads_traffic_minute      来自 Kafka 用户行为流
ads_business_trade_minute                  来自 MySQL 业务表，经 Maxwell + Flink 实时计算
ads_realtime_alert                         来自行为流异常规则
```

## 0. 节点与路径

```text
hadoop102: MySQL / Maxwell / ZooKeeper / Kafka / Flink JobManager / StarRocks FE
hadoop103: ZooKeeper / Kafka / Flink TaskManager / StarRocks BE
hadoop104: ZooKeeper / Kafka / Flink TaskManager
```

```text
PROJECT_HOME=/home/lizzy/flink-ecommerce-realtime-warehouse
KAFKA_HOME=/opt/module/kafka
ZK_HOME=/opt/module/zookeeper
FLINK_HOME=/opt/module/flink-1.17.0
SR_HOME=/opt/module/StarRocks-3.1.17-centos-amd64
MAXWELL_HOME=/opt/module/maxwell
```

所有命令默认在 `hadoop102` 执行。

## 1. 启动 ZooKeeper 和 Kafka

```bash
cd /home/lizzy/flink-ecommerce-realtime-warehouse
chmod +x scripts/vmware/*.sh
bash scripts/vmware/01-start-base.sh
```

该脚本会启动三台机器上的 ZooKeeper/Kafka，并创建行为流 topic：

```text
ods_user_behavior
```

检查：

```bash
/opt/module/kafka/bin/kafka-topics.sh \
  --bootstrap-server hadoop102:9092 \
  --list
```

## 2. 初始化 MySQL 业务实时源

```bash
bash scripts/vmware/02-init-mysql-source.sh
```

该脚本会：

```text
1. 检查 MySQL binlog 是否开启
2. 初始化 ecommerce 业务库
3. 初始化 user_info / category_info / sku_info 维表种子数据
4. 创建 Maxwell 用户和授权
```

MySQL binlog 必须满足：

```text
log_bin          ON
binlog_format   ROW
binlog_row_image FULL
Binlog_Do_DB     包含 ecommerce，或者为空
```

如果脚本提示 binlog 未开启，编辑 MySQL 配置：

```bash
sudo vim /etc/my.cnf
```

确认包含：

```ini
[mysqld]
server-id=1
log-bin=mysql-bin
binlog-format=ROW
binlog-row-image=FULL
binlog-do-db=ecommerce
```

重启 MySQL：

```bash
sudo systemctl restart mysqld
```

再次执行：

```bash
bash scripts/vmware/02-init-mysql-source.sh
```

## 3. 启动 StarRocks 并初始化 ADS 表

```bash
bash scripts/vmware/03-start-starrocks.sh
```

该脚本会启动 FE/BE，注册 BE，并初始化：

```text
ads_trade_minute
ads_traffic_minute
ads_realtime_alert
ads_business_trade_minute
```

检查：

```bash
mysql -h hadoop102 -P 9030 -uroot -e "SHOW BACKENDS;"
mysql -h hadoop102 -P 9030 -uflink -pflink ecommerce_ads -e "SHOW TABLES;"
```

注意：这里的 `mysql -P 9030` 连接的是 StarRocks FE 的 MySQL 协议端口，不是 MySQL 的 `3306`。

## 4. 启动 Maxwell

```bash
bash scripts/vmware/03-start-maxwell.sh
```

如果 Maxwell 报旧 binlog 位点不存在，可以重置本项目 Maxwell 位点后启动：

```bash
RESET_MAXWELL_POSITION=1 bash scripts/vmware/03-start-maxwell.sh
```

该脚本会使用 `/opt/module/maxwell`，生成项目专用配置：

```text
/opt/module/maxwell/config-ecommerce.properties
```

Maxwell 会监听 MySQL `ecommerce` 库下的业务表：

```text
order_info
order_detail
payment_info
coupon_use
```

并写入 Kafka：

```text
topic_db
```

检查 Maxwell：

```bash
ps -ef | grep maxwell | grep -v grep
tail -n 80 /opt/module/maxwell/ecommerce-maxwell.log
```

## 5. 启动业务数据模拟器

```bash
bash scripts/vmware/04-start-business-source.sh
```

业务模拟器会持续写 MySQL：

```text
order_info      下单主表
order_detail    订单明细
coupon_use      优惠券使用记录
payment_info    支付流水
```

每笔业务链路类似：

```text
INSERT order_info(status=CREATED)
INSERT order_detail
可选 INSERT coupon_use(status=USED)
INSERT payment_info(status=success/failed)
UPDATE order_info(status=PAID/PAY_FAILED)
```

这会持续产生 MySQL binlog，Maxwell 捕获后写入 Kafka `topic_db`。

检查 MySQL 是否有新增：

```bash
mysql -uroot -p000000 ecommerce -e "
SELECT COUNT(*) AS order_count FROM order_info;
SELECT COUNT(*) AS payment_count FROM payment_info;
SELECT COUNT(*) AS coupon_count FROM coupon_use;
"
```

检查 Maxwell Kafka 数据：

```bash
/opt/module/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server hadoop102:9092 \
  --topic topic_db \
  --max-messages 5
```

可以看到 Maxwell JSON，类似：

```json
{"database":"ecommerce","table":"payment_info","type":"insert","data":{"order_id":1000001,"payment_status":"success"}}
```

## 6. 启动行为数据模拟器

```bash
bash scripts/vmware/05-start-behavior-source.sh
```

行为模拟器会持续写 Kafka：

```text
ods_user_behavior
```

包含：

```text
expose / click / cart / favorite / order / pay
```

检查：

```bash
/opt/module/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server hadoop102:9092 \
  --topic ods_user_behavior \
  --max-messages 5
```

## 7. 提交 Flink 双源实时作业

```bash
bash scripts/vmware/06-start-flink-starrocks.sh
```

核心参数：

```text
--behavior-topic ods_user_behavior
--business-topic topic_db
--starrocks-url jdbc:mysql://hadoop102:9030/ecommerce_ads?useSSL=false&serverTimezone=Asia/Shanghai
--parallelism 1
```

检查 Flink：

```bash
/opt/module/flink-1.17.0/bin/flink list
```

正常应看到：

```text
Flink Ecommerce Realtime Warehouse (RUNNING)
```

## 8. 查询 StarRocks 结果

```bash
bash scripts/vmware/07-check-starrocks-result.sh
```

手动查询业务 ADS：

```bash
mysql -h hadoop102 -P 9030 -uflink -pflink ecommerce_ads -e "
SELECT COUNT(*) FROM ads_business_trade_minute;
SELECT *
FROM ads_business_trade_minute
ORDER BY updated_at DESC
LIMIT 10;
"
```

手动查询行为 ADS：

```bash
mysql -h hadoop102 -P 9030 -uflink -pflink ecommerce_ads -e "
SELECT COUNT(*) FROM ads_trade_minute;
SELECT COUNT(*) FROM ads_traffic_minute;
SELECT *
FROM ads_trade_minute
ORDER BY updated_at DESC
LIMIT 10;
"
```
starrocks到superset：
（1） conda activate superset
（2） gunicorn --workers 2 --timeout 120 --bind 0.0.0.0:8787 "superset.app:create_app()"
如果还不行先执行 superset db upgrade 和 superset init
## 9. 指标说明

`ads_business_trade_minute` 来自 MySQL 业务表实时变更：

```text
window_start              窗口开始时间
window_end                窗口结束时间
channel                   订单渠道
province                  订单省份
gmv                       支付成功金额
order_count               支付成功订单数
paid_user_count           支付成功用户数
payment_success_count     支付成功流水数
coupon_used_count         使用优惠券的订单数
coupon_discount_amount    优惠券优惠总额
updated_at                写入时间
```

`ads_trade_minute` 来自 Kafka 行为/交易事件流：

```text
gmv                       行为流 pay success 事件金额
order_count               行为流支付成功订单数
paid_user_count           行为流支付成功用户数
payment_success_count     行为流支付成功事件数
```

`ads_traffic_minute` 来自 Kafka 行为流：

```text
pv
uv
click_count
cart_count
favorite_count
```

## 10. 常见问题

### 10.1 topic_db 没数据

检查业务模拟器：

```bash
ps -ef | grep BusinessDataSimulator | grep -v grep
tail -n 80 /home/lizzy/flink-ecommerce-realtime-warehouse/business-simulator.log
```

检查 Maxwell：

```bash
ps -ef | grep maxwell | grep -v grep
tail -n 100 /opt/module/maxwell/ecommerce-maxwell.log
```

检查 MySQL binlog：

```bash
mysql -uroot -p000000 -e "
SHOW VARIABLES WHERE Variable_name IN ('log_bin','binlog_format','binlog_row_image');
"
```

### 10.2 Flink RUNNING 但 StarRocks 没有业务 ADS

检查 TaskManager 日志：

```bash
grep -nE "Exception|ERROR|Access denied|JDBC|StarRocks|FAILED|Maxwell" \
  /opt/module/flink-1.17.0/log/*taskexecutor*.log | tail -n 160
```

检查 StarRocks 权限：

```bash
mysql -h hadoop102 -P 9030 -uroot -e "SHOW GRANTS FOR 'flink'@'%';"
```

### 10.3 虚拟机很卡

每台 1GB 内存同时跑 Kafka、Flink、StarRocks、MySQL、Maxwell 会比较吃力。建议：

```text
1. hadoop102 至少 2GB-4GB 内存
2. Flink parallelism 保持 1
3. BusinessDataSimulator TPS 先用 1-2
4. EcommerceEventSimulator EPS 先用 5-20
```

查看资源：

```bash
free -m
jps -l
```

## 11. 停止演示

```bash
bash scripts/vmware/08-stop-demo.sh
```

手动取消 Flink 作业：

```bash
/opt/module/flink-1.17.0/bin/flink list
/opt/module/flink-1.17.0/bin/flink cancel <JobID>
```

手动停止模拟器和 Maxwell：

```bash
pkill -f EcommerceEventSimulator
pkill -f BusinessDataSimulator
pkill -f "maxwell.*config-ecommerce.properties"
```
