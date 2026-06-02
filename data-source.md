# 数据源设计

本项目使用模拟数据，但字段、事件链路和异常特征按真实电商业务组织，避免变成没有业务含义的随机数。

## 1. Kafka 用户行为日志

Topic: `ods_user_behavior`

事件类型：

- `expose`：商品曝光
- `click`：商品点击
- `cart`：加入购物车
- `favorite`：收藏
- `order`：提交订单
- `pay`：支付结果

核心字段：

- `event_id`：事件唯一 ID，用于状态去重
- `user_id`：用户 ID
- `session_id`：会话 ID
- `event_type`：事件类型
- `sku_id`：商品 ID
- `category_id`：类目 ID
- `page_id`：页面 ID
- `channel`：流量渠道，例如 app、web、douyin、xiaohongshu
- `province`：省份
- `device_type`：设备类型
- `event_time`：事件发生时间，毫秒时间戳
- `trace_id`：一次用户访问链路 ID
- `order_id`：下单和支付事件关联的订单 ID
- `payment_id`：支付事件 ID
- `amount`：订单或支付金额
- `payment_status`：支付状态，`success` 或 `failed`

日志样例：

```json
{
  "eventId": "evt-100001",
  "userId": 2188,
  "sessionId": "2f8c2cc5-1a70-4c36-8a5d-80bff3d24741",
  "eventType": "pay",
  "skuId": 1001,
  "categoryId": 101,
  "pageId": "payment",
  "channel": "douyin",
  "province": "Guangdong",
  "deviceType": "ios",
  "eventTime": 1780229723000,
  "traceId": "d4ab3d1a-1c2f-44c4-b148-7936e68f5dbb",
  "orderId": 900001,
  "paymentId": 800001,
  "amount": 3999.00,
  "paymentStatus": "success"
}
```

业务特征：

- 模拟一次用户链路：曝光 -> 点击 -> 加购 -> 下单 -> 支付。
- 晚间 20:00-23:00 提高购买概率，模拟电商晚高峰。
- 促销 SKU 有更高曝光和购买权重，模拟热门商品。
- 支付事件延迟 1-10 分钟到达，模拟真实支付链路。
- 随机制造重复事件，验证 Flink 状态去重。
- 随机制造乱序和迟到事件，验证 Watermark 与侧输出流。
- 每小时 45-50 分钟提高支付失败率，模拟支付通道波动。

## 2. MySQL 业务库

初始化脚本：`infra/mysql/init.sql`

核心表：

- `user_info`：用户基础信息和会员等级
- `category_info`：商品类目
- `sku_info`：商品信息、品牌、价格、促销标识
- `order_info`：订单主表
- `order_detail`：订单明细
- `payment_info`：支付流水
- `coupon_use`：优惠券使用记录

MySQL 的作用：

- 提供更接近真实业务系统的表结构。
- 支持后续用 Flink CDC 同步维表或业务变更数据。
- 可扩展为订单和支付数据也写入 MySQL，再由 Flink CDC 接入。

当前可运行主链路优先使用 Kafka 行为日志驱动实时计算；MySQL CDC 设计保留在 `src/main/resources/flink-sql-realtime-warehouse.sql` 中，用于展示维表同步和实时数仓扩展能力。
