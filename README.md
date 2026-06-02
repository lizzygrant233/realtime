# Flink 电商实时数仓与经营监控

这是一个面向数据开发实习简历的 Flink 实时项目。项目使用模拟但贴近真实业务的数据源，覆盖 Kafka 实时埋点、Flink DataStream 清洗聚合、事件时间和 Watermark、状态去重、侧输出流、实时异常告警、StarRocks ADS 层以及 Superset 看板。

## 架构

```text
用户行为模拟器 -> Kafka(ODS)
                 |
                 v
           Flink DataStream
   清洗 / 去重 / Watermark / 迟到数据分流
   分钟级窗口聚合 / 状态计算 / 异常告警
                 |
                 v
          StarRocks(ADS) -> Superset

MySQL 业务库 -> Flink CDC/FlinkSQL 维表方案
```

## 数据源设计

项目采用两类数据源：

- Kafka 用户行为日志：模拟曝光、点击、加购、收藏、下单、支付等 App/前端埋点事件。
- MySQL 业务库：提供用户、商品、类目、订单、支付等业务表，作为 Flink CDC 和维表关联的设计基础。

模拟器会尽量贴近真实电商特征：

- 20:00-23:00 购买概率更高，模拟晚高峰。
- 促销 SKU 权重更高，形成热门商品和热点 key。
- 支付事件相对下单事件延迟 1-10 分钟。
- 约 1.5% 事件重复发送，用来验证状态去重。
- 约 4%-6% 事件乱序或明显迟到，用来验证 Watermark 和侧输出流。
- 每小时 45-50 分钟提高支付失败率，模拟第三方支付通道波动。

## 快速开始

启动基础设施：

```bash
docker compose up -d
```

打包项目：

```bash
mvn -Dmaven.repo.local=.m2/repository -DskipTests package
```

启动模拟数据：

```bash
java -cp target/flink-ecommerce-realtime-warehouse-1.0.0.jar \
  com.resume.realtime.simulator.EcommerceEventSimulator \
  --bootstrap-servers localhost:9092 \
  --topic ods_user_behavior \
  --eps 30
```

启动 Flink 实时作业：

```bash
java -cp target/flink-ecommerce-realtime-warehouse-1.0.0.jar \
  com.resume.realtime.job.EcommerceRealtimeWarehouseJob \
  --bootstrap-servers localhost:9092 \
  --behavior-topic ods_user_behavior \
  --starrocks-url "jdbc:mysql://localhost:9030/ecommerce_ads?useSSL=false&serverTimezone=Asia/Shanghai" \
  --parallelism 2
```

Windows PowerShell 可以直接运行：

```powershell
.\run-simulator.ps1
.\run-job.ps1
```

## Superset

- URL: `http://localhost:8088`
- User: `admin`
- Password: `admin`

进入 Superset 后添加 StarRocks 数据库：

```text
mysql+pymysql://root:@starrocks:9030/ecommerce_ads
```

图表 SQL 参考：

```text
infra/superset/dashboard-sql.md
```

## 主要文件

- `src/main/java/com/resume/realtime/simulator/EcommerceEventSimulator.java`：贴合业务的 Kafka 模拟数据源。
- `src/main/java/com/resume/realtime/job/EcommerceRealtimeWarehouseJob.java`：Flink 实时清洗、去重、聚合和告警主作业。
- `src/main/resources/flink-sql-realtime-warehouse.sql`：FlinkSQL CDC 和实时 ADS 示例。
- `infra/mysql/init.sql`：MySQL 电商业务表。
- `infra/starrocks/init.sql`：StarRocks ADS 表。
- `infra/superset/dashboard-sql.md`：Superset 图表 SQL 模板。
- `docs/data-source.md`：数据源设计说明。
- `docs/resume.md`：可写入简历的项目描述。

## 可展示能力

- ODS、DWD、DIM、DWS、ADS 实时数仓分层思路。
- Kafka 实时日志接入。
- Flink Checkpoint、事件时间、Watermark、窗口函数。
- DataStream API、KeyedState、ProcessFunction、侧输出流。
- StarRocks 实时 OLAP 查询层。
- Superset 实时经营监控看板。
