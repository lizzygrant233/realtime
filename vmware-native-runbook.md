# VMware 集群原生运行手册

这份手册适用于不使用 Docker，直接在 VMware 虚拟机集群中启动 Kafka、Flink、MySQL、StarRocks、Superset 的方式。

## 1. 推荐节点规划

三台虚拟机示例：

```text
node01: ZooKeeper、Kafka、MySQL、Superset
node02: Flink JobManager、StarRocks FE
node03: Flink TaskManager、StarRocks BE
```

资源较少时也可以先用单机版：

```text
node01: ZooKeeper、Kafka、MySQL、Flink、StarRocks、Superset
```

下面命令里的节点名可以替换成你的实际 IP，例如 `192.168.88.101`。

## 2. 启动 MySQL

在 MySQL 所在节点执行：

```bash
systemctl start mysqld
systemctl status mysqld
```

初始化电商业务库：

```bash
mysql -uroot -proot < infra/mysql/init.sql
```

检查：

```bash
mysql -uroot -proot -e "USE ecommerce; SHOW TABLES;"
```

如果后续要做 Flink CDC，需要开启 binlog。`my.cnf` 建议包含：

```ini
[mysqld]
server-id=1
log-bin=mysql-bin
binlog-format=ROW
binlog-row-image=FULL
```

改完后重启：

```bash
systemctl restart mysqld
```

## 3. 启动 ZooKeeper 和 Kafka

在 Kafka 所在节点执行：

```bash
zkServer.sh start
zkServer.sh status
```

启动 Kafka：

```bash
kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties
```

创建 topic：

```bash
kafka-topics.sh \
  --bootstrap-server node01:9092 \
  --create \
  --if-not-exists \
  --topic ods_user_behavior \
  --partitions 3 \
  --replication-factor 1
```

检查 topic：

```bash
kafka-topics.sh --bootstrap-server node01:9092 --list
```

如果是多节点 Kafka，确认 `server.properties` 中的 `advertised.listeners` 是其他虚拟机能访问的主机名或 IP。

## 4. 启动 StarRocks

在 FE 节点启动 FE：

```bash
$STARROCKS_HOME/fe/bin/start_fe.sh --daemon
```

检查 FE：

```bash
mysql -h node02 -P 9030 -uroot -e "SHOW PROC '/frontends';"
```

在 BE 节点启动 BE：

```bash
$STARROCKS_HOME/be/bin/start_be.sh --daemon
```

把 BE 加入 FE，下面命令在能连接 FE 的节点执行：

```bash
mysql -h node02 -P 9030 -uroot -e "ALTER SYSTEM ADD BACKEND 'node03:9050';"
```

检查 BE：

```bash
mysql -h node02 -P 9030 -uroot -e "SHOW PROC '/backends';"
```

初始化 ADS 表：

```bash
mysql -h node02 -P 9030 -uroot < infra/starrocks/init.sql
```

检查：

```bash
mysql -h node02 -P 9030 -uroot -e "USE ecommerce_ads; SHOW TABLES;"
```

## 5. 启动 Flink 集群

在 Flink 主节点确认配置：

```bash
vi $FLINK_HOME/conf/flink-conf.yaml
```

关键配置示例：

```yaml
jobmanager.rpc.address: node02
parallelism.default: 2
taskmanager.numberOfTaskSlots: 2
state.checkpoints.dir: file:///tmp/flink-checkpoints
```

配置 workers：

```bash
vi $FLINK_HOME/conf/workers
```

示例：

```text
node03
```

启动 Flink：

```bash
$FLINK_HOME/bin/start-cluster.sh
```

查看 Web UI：

```text
http://node02:8081
```

## 6. 打包项目

在项目目录执行：

```bash
mvn -DskipTests package
```

生成的 jar：

```text
target/flink-ecommerce-realtime-warehouse-1.0.0.jar
```

## 7. 启动模拟数据

在能访问 Kafka 的节点执行：

```bash
java -cp target/flink-ecommerce-realtime-warehouse-1.0.0.jar \
  com.resume.realtime.simulator.EcommerceEventSimulator \
  --bootstrap-servers node01:9092 \
  --topic ods_user_behavior \
  --eps 30
```

可以开另一个窗口检查 Kafka 是否有数据：

```bash
kafka-console-consumer.sh \
  --bootstrap-server node01:9092 \
  --topic ods_user_behavior \
  --from-beginning \
  --max-messages 5
```

## 8. 提交 Flink 实时作业

在 Flink 主节点执行：

```bash
flink run \
  -c com.resume.realtime.job.EcommerceRealtimeWarehouseJob \
  target/flink-ecommerce-realtime-warehouse-1.0.0.jar \
  --bootstrap-servers node01:9092 \
  --behavior-topic ods_user_behavior \
  --starrocks-url "jdbc:mysql://node02:9030/ecommerce_ads?useSSL=false&serverTimezone=Asia/Shanghai" \
  --parallelism 2
```

在 Flink Web UI 查看作业是否 Running：

```text
http://node02:8081
```

## 9. 查询 StarRocks 结果

```bash
mysql -h node02 -P 9030 -uroot ecommerce_ads
```

执行：

```sql
SELECT * FROM ads_trade_minute ORDER BY window_start DESC LIMIT 10;
SELECT * FROM ads_traffic_minute ORDER BY window_start DESC LIMIT 10;
SELECT * FROM ads_realtime_alert ORDER BY event_time DESC LIMIT 10;
```

## 10. 启动 Superset

如果你用 Python 环境安装 Superset：

```bash
pip install apache-superset pymysql mysqlclient
superset db upgrade
superset fab create-admin \
  --username admin \
  --firstname Realtime \
  --lastname Admin \
  --email admin@example.com \
  --password admin
superset init
superset run -h 0.0.0.0 -p 8088
```

访问：

```text
http://node01:8088
```

添加 StarRocks 数据库：

```text
mysql+pymysql://root:@node02:9030/ecommerce_ads
```

图表 SQL 见：

```text
infra/superset/dashboard-sql.md
```

## 11. 常见问题

- Kafka 消费不到数据：检查 `advertised.listeners` 是否写成了其他节点可访问的 IP 或主机名。
- Flink 写 StarRocks 失败：检查 `node02:9030` 能否从 Flink 节点访问。
- StarRocks 表创建失败：先确认 FE 和 BE 都 Alive，再执行建表脚本。
- Superset 连接失败：确认已安装 `pymysql`，并使用 `mysql+pymysql://root:@node02:9030/ecommerce_ads`。
