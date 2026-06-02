package com.resume.realtime.job;

import com.resume.realtime.common.JsonUtil;
import com.resume.realtime.model.BusinessPaymentFact;
import com.resume.realtime.model.BusinessTradeMinuteMetric;
import com.resume.realtime.model.MaxwellRecord;
import com.resume.realtime.model.RealtimeAlert;
import com.resume.realtime.model.TradeMinuteMetric;
import com.resume.realtime.model.TrafficMinuteMetric;
import com.resume.realtime.model.UserBehaviorEvent;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.math.BigDecimal;
import java.io.Serializable;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

public class EcommerceRealtimeWarehouseJob {
    private static final OutputTag<String> DIRTY_DATA = new OutputTag<String>("dwd_dirty_data") {
    };
    private static final OutputTag<UserBehaviorEvent> LATE_DATA = new OutputTag<UserBehaviorEvent>("dwd_late_data") {
    };

    public static void main(String[] args) throws Exception {
        JobConfig config = JobConfig.fromArgs(args);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(config.parallelism);
        env.enableCheckpointing(60_000L, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(120_000L);
        env.getConfig().setAutoWatermarkInterval(1000L);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(config.bootstrapServers)
                .setTopics(config.behaviorTopic)
                .setGroupId(config.groupId)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        SingleOutputStreamOperator<UserBehaviorEvent> parsed = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "ods_user_behavior_kafka")
                .process(new ParseAndValidateFunction())
                .name("ods_to_dwd_parse_validate");

        WatermarkStrategy<UserBehaviorEvent> watermarkStrategy = WatermarkStrategy
                .<UserBehaviorEvent>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                .withTimestampAssigner(new SerializableTimestampAssigner<UserBehaviorEvent>() {
                    @Override
                    public long extractTimestamp(UserBehaviorEvent event, long recordTimestamp) {
                        return event.getEventTime();
                    }
                });

        SingleOutputStreamOperator<UserBehaviorEvent> cleaned = parsed
                .assignTimestampsAndWatermarks(watermarkStrategy)
                .keyBy(UserBehaviorEvent::getEventId)
                .process(new DeduplicateFunction())
                .name("dwd_event_deduplicate");

        SingleOutputStreamOperator<UserBehaviorEvent> normalEvents = cleaned
                .keyBy(UserBehaviorEvent::getUserId)
                .process(new LateDataRouterFunction(10 * 60 * 1000L))
                .name("dwd_late_data_router");

        DataStream<TradeMinuteMetric> tradeMetrics = normalEvents
                .filter(event -> "pay".equals(event.getEventType()) && "success".equals(event.getPaymentStatus()))
                .keyBy(event -> event.getChannel() + "|" + event.getProvince())
                .window(TumblingEventTimeWindows.of(Time.minutes(1)))
                .aggregate(new TradeAccumulator(), new TradeWindowResult())
                .name("dws_trade_minute");

        DataStream<TrafficMinuteMetric> trafficMetrics = normalEvents
                .filter(event -> !"pay".equals(event.getEventType()) && !"order".equals(event.getEventType()))
                .keyBy(event -> event.getChannel() + "|" + event.getPageId())
                .window(TumblingEventTimeWindows.of(Time.minutes(1)))
                .aggregate(new TrafficAccumulator(), new TrafficWindowResult())
                .name("dws_traffic_minute");

        DataStream<RealtimeAlert> alerts = normalEvents
                .keyBy(event -> event.getUserId() + "|" + event.getSkuId())
                .process(new RealtimeAlertFunction())
                .name("ads_realtime_alert_rule");

        KafkaSource<String> businessSource = KafkaSource.<String>builder()
                .setBootstrapServers(config.bootstrapServers)
                .setTopics(config.businessTopic)
                .setGroupId(config.groupId + "-business")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        SingleOutputStreamOperator<MaxwellRecord> businessChanges = env
                .fromSource(businessSource, WatermarkStrategy.noWatermarks(), "ods_db_maxwell_kafka")
                .process(new ParseMaxwellFunction())
                .name("ods_db_parse_filter");

        DataStream<BusinessPaymentFact> businessPaymentFacts = businessChanges
                .keyBy(EcommerceRealtimeWarehouseJob::businessOrderKey)
                .process(new BusinessPaymentFactFunction())
                .name("dwd_business_payment_fact");

        WatermarkStrategy<BusinessPaymentFact> businessWatermarkStrategy = WatermarkStrategy
                .<BusinessPaymentFact>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                .withTimestampAssigner(new SerializableTimestampAssigner<BusinessPaymentFact>() {
                    @Override
                    public long extractTimestamp(BusinessPaymentFact fact, long recordTimestamp) {
                        return fact.getPaymentTime();
                    }
                });

        DataStream<BusinessTradeMinuteMetric> businessTradeMetrics = businessPaymentFacts
                .assignTimestampsAndWatermarks(businessWatermarkStrategy)
                .keyBy(fact -> fact.getChannel() + "|" + fact.getProvince())
                .window(TumblingEventTimeWindows.of(Time.minutes(1)))
                .aggregate(new BusinessTradeAccumulator(), new BusinessTradeWindowResult())
                .name("dws_business_trade_minute");

        tradeMetrics.addSink(JdbcSink.sink(
                "INSERT INTO ecommerce_ads.ads_trade_minute " +
                        "(window_start, window_end, channel, province, gmv, order_count, paid_user_count, payment_success_count) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (PreparedStatement ps, TradeMinuteMetric metric) -> {
                    ps.setTimestamp(1, metric.getWindowStart());
                    ps.setTimestamp(2, metric.getWindowEnd());
                    ps.setString(3, metric.getChannel());
                    ps.setString(4, metric.getProvince());
                    ps.setBigDecimal(5, metric.getGmv());
                    ps.setLong(6, metric.getOrderCount());
                    ps.setLong(7, metric.getPaidUserCount());
                    ps.setLong(8, metric.getPaymentSuccessCount());
                },
                jdbcExecutionOptions(),
                jdbcConnectionOptions(config.starrocksUrl, config.jdbcUser, config.jdbcPassword)
        )).name("ads_trade_minute_starrocks");

        trafficMetrics.addSink(JdbcSink.sink(
                "INSERT INTO ecommerce_ads.ads_traffic_minute " +
                        "(window_start, window_end, channel, page_id, pv, uv, click_count, cart_count, favorite_count) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (PreparedStatement ps, TrafficMinuteMetric metric) -> {
                    ps.setTimestamp(1, metric.getWindowStart());
                    ps.setTimestamp(2, metric.getWindowEnd());
                    ps.setString(3, metric.getChannel());
                    ps.setString(4, metric.getPageId());
                    ps.setLong(5, metric.getPv());
                    ps.setLong(6, metric.getUv());
                    ps.setLong(7, metric.getClickCount());
                    ps.setLong(8, metric.getCartCount());
                    ps.setLong(9, metric.getFavoriteCount());
                },
                jdbcExecutionOptions(),
                jdbcConnectionOptions(config.starrocksUrl, config.jdbcUser, config.jdbcPassword)
        )).name("ads_traffic_minute_starrocks");

        alerts.addSink(JdbcSink.sink(
                "INSERT INTO ecommerce_ads.ads_realtime_alert " +
                        "(alert_id, alert_type, alert_level, object_id, description, event_time, metric_value) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (PreparedStatement ps, RealtimeAlert alert) -> {
                    ps.setString(1, alert.getAlertId());
                    ps.setString(2, alert.getAlertType());
                    ps.setString(3, alert.getAlertLevel());
                    ps.setString(4, alert.getObjectId());
                    ps.setString(5, alert.getDescription());
                    ps.setTimestamp(6, alert.getEventTime());
                    ps.setDouble(7, alert.getMetricValue());
                },
                jdbcExecutionOptions(),
                jdbcConnectionOptions(config.starrocksUrl, config.jdbcUser, config.jdbcPassword)
        )).name("ads_realtime_alert_starrocks");

        businessTradeMetrics.addSink(JdbcSink.sink(
                "INSERT INTO ecommerce_ads.ads_business_trade_minute " +
                        "(window_start, window_end, channel, province, gmv, order_count, paid_user_count, payment_success_count, coupon_used_count, coupon_discount_amount) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (PreparedStatement ps, BusinessTradeMinuteMetric metric) -> {
                    ps.setTimestamp(1, metric.getWindowStart());
                    ps.setTimestamp(2, metric.getWindowEnd());
                    ps.setString(3, metric.getChannel());
                    ps.setString(4, metric.getProvince());
                    ps.setBigDecimal(5, metric.getGmv());
                    ps.setLong(6, metric.getOrderCount());
                    ps.setLong(7, metric.getPaidUserCount());
                    ps.setLong(8, metric.getPaymentSuccessCount());
                    ps.setLong(9, metric.getCouponUsedCount());
                    ps.setBigDecimal(10, metric.getCouponDiscountAmount());
                },
                jdbcExecutionOptions(),
                jdbcConnectionOptions(config.starrocksUrl, config.jdbcUser, config.jdbcPassword)
        )).name("ads_business_trade_minute_starrocks");

        parsed.getSideOutput(DIRTY_DATA).print("dirty-data");
        businessChanges.getSideOutput(DIRTY_DATA).print("dirty-maxwell-data");
        normalEvents.getSideOutput(LATE_DATA).map((MapFunction<UserBehaviorEvent, String>) JsonUtil::toJson).print("late-data");

        env.execute("Flink Ecommerce Realtime Warehouse");
    }

    private static JdbcExecutionOptions jdbcExecutionOptions() {
        return JdbcExecutionOptions.builder()
                .withBatchSize(200)
                .withBatchIntervalMs(3000)
                .withMaxRetries(3)
                .build();
    }

    private static JdbcConnectionOptions jdbcConnectionOptions(String starrocksUrl, String jdbcUser, String jdbcPassword) {
        return new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                .withUrl(starrocksUrl)
                .withDriverName("com.mysql.cj.jdbc.Driver")
                .withUsername(jdbcUser)
                .withPassword(jdbcPassword)
                .build();
    }

    private static class ParseAndValidateFunction extends org.apache.flink.streaming.api.functions.ProcessFunction<String, UserBehaviorEvent> {
        @Override
        public void processElement(String value, Context ctx, Collector<UserBehaviorEvent> out) {
            try {
                UserBehaviorEvent event = JsonUtil.fromJson(value, UserBehaviorEvent.class);
                if (event.getEventId() == null || event.getUserId() == null || event.getEventType() == null || event.getEventTime() == null) {
                    ctx.output(DIRTY_DATA, value);
                    return;
                }
                out.collect(event);
            } catch (Exception e) {
                ctx.output(DIRTY_DATA, value);
            }
        }
    }

    private static class ParseMaxwellFunction extends org.apache.flink.streaming.api.functions.ProcessFunction<String, MaxwellRecord> {
        @Override
        public void processElement(String value, Context ctx, Collector<MaxwellRecord> out) {
            try {
                MaxwellRecord record = JsonUtil.fromJson(value, MaxwellRecord.class);
                if (!"ecommerce".equals(record.getDatabase()) || record.getData() == null) {
                    return;
                }
                if (!"insert".equals(record.getType()) && !"update".equals(record.getType())) {
                    return;
                }
                String table = record.getTable();
                if ("order_info".equals(table) || "payment_info".equals(table) || "coupon_use".equals(table) || "order_detail".equals(table)) {
                    out.collect(record);
                }
            } catch (Exception e) {
                ctx.output(DIRTY_DATA, value);
            }
        }
    }

    private static String businessOrderKey(MaxwellRecord record) {
        JsonNode data = record.getData();
        if (data == null) {
            return "unknown";
        }
        JsonNode orderId = data.get("order_id");
        return orderId == null || orderId.isNull() ? "unknown" : orderId.asText();
    }

    private static class BusinessOrderState implements Serializable {
        private static final long serialVersionUID = 1L;
        Long orderId;
        Long userId;
        String channel;
        String province;
        BigDecimal orderAmount = BigDecimal.ZERO;
        Long paymentId;
        BigDecimal paymentAmount = BigDecimal.ZERO;
        String paymentStatus;
        Long paymentTime;
        BigDecimal couponDiscountAmount = BigDecimal.ZERO;
        boolean couponUsed;
        boolean emitted;
    }

    private static class BusinessPaymentFactFunction extends KeyedProcessFunction<String, MaxwellRecord, BusinessPaymentFact> {
        private transient ValueState<BusinessOrderState> state;

        @Override
        public void open(Configuration parameters) {
            ValueStateDescriptor<BusinessOrderState> descriptor = new ValueStateDescriptor<>("business_order_state", BusinessOrderState.class);
            descriptor.enableTimeToLive(org.apache.flink.api.common.state.StateTtlConfig
                    .newBuilder(org.apache.flink.api.common.time.Time.hours(2))
                    .setUpdateType(org.apache.flink.api.common.state.StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .build());
            state = getRuntimeContext().getState(descriptor);
        }

        @Override
        public void processElement(MaxwellRecord record, Context ctx, Collector<BusinessPaymentFact> out) throws Exception {
            BusinessOrderState current = state.value();
            if (current == null) {
                current = new BusinessOrderState();
            }

            JsonNode data = record.getData();
            if ("order_info".equals(record.getTable())) {
                current.orderId = longValue(data, "order_id");
                current.userId = longValue(data, "user_id");
                current.channel = textValue(data, "channel", "unknown");
                current.province = textValue(data, "province", "unknown");
                current.orderAmount = decimalValue(data, "order_amount", current.orderAmount);
            } else if ("payment_info".equals(record.getTable())) {
                current.orderId = longValue(data, "order_id");
                current.userId = longValue(data, "user_id");
                current.paymentId = longValue(data, "payment_id");
                current.paymentAmount = decimalValue(data, "payment_amount", current.paymentAmount);
                current.paymentStatus = textValue(data, "payment_status", current.paymentStatus);
                current.paymentTime = datetimeMillis(data, "callback_time", record.getTs());
            } else if ("coupon_use".equals(record.getTable())) {
                current.orderId = longValue(data, "order_id");
                String useStatus = textValue(data, "use_status", "");
                if ("USED".equals(useStatus)) {
                    current.couponUsed = true;
                    current.couponDiscountAmount = current.couponDiscountAmount.add(decimalValue(data, "discount_amount", BigDecimal.ZERO));
                }
            }

            if (!current.emitted
                    && current.orderId != null
                    && current.userId != null
                    && current.channel != null
                    && "success".equals(current.paymentStatus)
                    && current.paymentAmount != null
                    && current.paymentTime != null) {
                out.collect(new BusinessPaymentFact(
                        current.orderId,
                        current.userId,
                        current.channel,
                        current.province == null ? "unknown" : current.province,
                        current.paymentAmount,
                        current.paymentTime,
                        current.couponDiscountAmount,
                        current.couponUsed
                ));
                current.emitted = true;
            }
            state.update(current);
        }
    }

    private static class DeduplicateFunction extends KeyedProcessFunction<String, UserBehaviorEvent, UserBehaviorEvent> {
        private transient ValueState<Boolean> seen;

        @Override
        public void open(Configuration parameters) {
            ValueStateDescriptor<Boolean> descriptor = new ValueStateDescriptor<>("event_seen", Boolean.class);
            descriptor.enableTimeToLive(org.apache.flink.api.common.state.StateTtlConfig
                    .newBuilder(org.apache.flink.api.common.time.Time.hours(2))
                    .setUpdateType(org.apache.flink.api.common.state.StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .build());
            seen = getRuntimeContext().getState(descriptor);
        }

        @Override
        public void processElement(UserBehaviorEvent event, Context ctx, Collector<UserBehaviorEvent> out) throws Exception {
            if (seen.value() == null) {
                seen.update(true);
                out.collect(event);
            }
        }
    }

    private static class LateDataRouterFunction extends KeyedProcessFunction<Long, UserBehaviorEvent, UserBehaviorEvent> {
        private final long maxLateMillis;

        private LateDataRouterFunction(long maxLateMillis) {
            this.maxLateMillis = maxLateMillis;
        }

        @Override
        public void processElement(UserBehaviorEvent event, Context ctx, Collector<UserBehaviorEvent> out) {
            long watermark = ctx.timerService().currentWatermark();
            if (watermark > 0 && event.getEventTime() < watermark - maxLateMillis) {
                ctx.output(LATE_DATA, event);
            } else {
                out.collect(event);
            }
        }
    }

    private static class TradeAgg {
        BigDecimal gmv = BigDecimal.ZERO;
        Set<Long> orders = new HashSet<>();
        Set<Long> users = new HashSet<>();
        long paymentSuccessCount = 0L;
    }

    private static class TradeAccumulator implements AggregateFunction<UserBehaviorEvent, TradeAgg, TradeAgg> {
        @Override
        public TradeAgg createAccumulator() {
            return new TradeAgg();
        }

        @Override
        public TradeAgg add(UserBehaviorEvent event, TradeAgg acc) {
            if (event.getAmount() != null) {
                acc.gmv = acc.gmv.add(event.getAmount());
            }
            if (event.getOrderId() != null) {
                acc.orders.add(event.getOrderId());
            }
            acc.users.add(event.getUserId());
            acc.paymentSuccessCount++;
            return acc;
        }

        @Override
        public TradeAgg getResult(TradeAgg acc) {
            return acc;
        }

        @Override
        public TradeAgg merge(TradeAgg a, TradeAgg b) {
            a.gmv = a.gmv.add(b.gmv);
            a.orders.addAll(b.orders);
            a.users.addAll(b.users);
            a.paymentSuccessCount += b.paymentSuccessCount;
            return a;
        }
    }

    private static class TradeWindowResult extends ProcessWindowFunction<TradeAgg, TradeMinuteMetric, String, TimeWindow> {
        @Override
        public void process(String key, Context context, Iterable<TradeAgg> elements, Collector<TradeMinuteMetric> out) {
            String[] parts = key.split("\\|", 2);
            TradeAgg acc = elements.iterator().next();
            out.collect(new TradeMinuteMetric(
                    new Timestamp(context.window().getStart()),
                    new Timestamp(context.window().getEnd()),
                    parts[0],
                    parts.length > 1 ? parts[1] : "unknown",
                    acc.gmv,
                    acc.orders.size(),
                    acc.users.size(),
                    acc.paymentSuccessCount
            ));
        }
    }

    private static class TrafficAgg {
        long pv = 0L;
        Set<Long> users = new HashSet<>();
        long clickCount = 0L;
        long cartCount = 0L;
        long favoriteCount = 0L;
    }

    private static class TrafficAccumulator implements AggregateFunction<UserBehaviorEvent, TrafficAgg, TrafficAgg> {
        @Override
        public TrafficAgg createAccumulator() {
            return new TrafficAgg();
        }

        @Override
        public TrafficAgg add(UserBehaviorEvent event, TrafficAgg acc) {
            acc.pv++;
            acc.users.add(event.getUserId());
            if ("click".equals(event.getEventType())) {
                acc.clickCount++;
            } else if ("cart".equals(event.getEventType())) {
                acc.cartCount++;
            } else if ("favorite".equals(event.getEventType())) {
                acc.favoriteCount++;
            }
            return acc;
        }

        @Override
        public TrafficAgg getResult(TrafficAgg acc) {
            return acc;
        }

        @Override
        public TrafficAgg merge(TrafficAgg a, TrafficAgg b) {
            a.pv += b.pv;
            a.users.addAll(b.users);
            a.clickCount += b.clickCount;
            a.cartCount += b.cartCount;
            a.favoriteCount += b.favoriteCount;
            return a;
        }
    }

    private static class TrafficWindowResult extends ProcessWindowFunction<TrafficAgg, TrafficMinuteMetric, String, TimeWindow> {
        @Override
        public void process(String key, Context context, Iterable<TrafficAgg> elements, Collector<TrafficMinuteMetric> out) {
            String[] parts = key.split("\\|", 2);
            TrafficAgg acc = elements.iterator().next();
            out.collect(new TrafficMinuteMetric(
                    new Timestamp(context.window().getStart()),
                    new Timestamp(context.window().getEnd()),
                    parts[0],
                    parts.length > 1 ? parts[1] : "unknown",
                    acc.pv,
                    acc.users.size(),
                    acc.clickCount,
                    acc.cartCount,
                    acc.favoriteCount
            ));
        }
    }

    private static class BusinessTradeAgg {
        BigDecimal gmv = BigDecimal.ZERO;
        Set<Long> orders = new HashSet<>();
        Set<Long> users = new HashSet<>();
        long paymentSuccessCount = 0L;
        long couponUsedCount = 0L;
        BigDecimal couponDiscountAmount = BigDecimal.ZERO;
    }

    private static class BusinessTradeAccumulator implements AggregateFunction<BusinessPaymentFact, BusinessTradeAgg, BusinessTradeAgg> {
        @Override
        public BusinessTradeAgg createAccumulator() {
            return new BusinessTradeAgg();
        }

        @Override
        public BusinessTradeAgg add(BusinessPaymentFact fact, BusinessTradeAgg acc) {
            if (fact.getPaymentAmount() != null) {
                acc.gmv = acc.gmv.add(fact.getPaymentAmount());
            }
            if (fact.getOrderId() != null) {
                acc.orders.add(fact.getOrderId());
            }
            if (fact.getUserId() != null) {
                acc.users.add(fact.getUserId());
            }
            acc.paymentSuccessCount++;
            if (fact.isCouponUsed()) {
                acc.couponUsedCount++;
                if (fact.getCouponDiscountAmount() != null) {
                    acc.couponDiscountAmount = acc.couponDiscountAmount.add(fact.getCouponDiscountAmount());
                }
            }
            return acc;
        }

        @Override
        public BusinessTradeAgg getResult(BusinessTradeAgg acc) {
            return acc;
        }

        @Override
        public BusinessTradeAgg merge(BusinessTradeAgg a, BusinessTradeAgg b) {
            a.gmv = a.gmv.add(b.gmv);
            a.orders.addAll(b.orders);
            a.users.addAll(b.users);
            a.paymentSuccessCount += b.paymentSuccessCount;
            a.couponUsedCount += b.couponUsedCount;
            a.couponDiscountAmount = a.couponDiscountAmount.add(b.couponDiscountAmount);
            return a;
        }
    }

    private static class BusinessTradeWindowResult extends ProcessWindowFunction<BusinessTradeAgg, BusinessTradeMinuteMetric, String, TimeWindow> {
        @Override
        public void process(String key, Context context, Iterable<BusinessTradeAgg> elements, Collector<BusinessTradeMinuteMetric> out) {
            String[] parts = key.split("\\|", 2);
            BusinessTradeAgg acc = elements.iterator().next();
            out.collect(new BusinessTradeMinuteMetric(
                    new Timestamp(context.window().getStart()),
                    new Timestamp(context.window().getEnd()),
                    parts[0],
                    parts.length > 1 ? parts[1] : "unknown",
                    acc.gmv,
                    acc.orders.size(),
                    acc.users.size(),
                    acc.paymentSuccessCount,
                    acc.couponUsedCount,
                    acc.couponDiscountAmount
            ));
        }
    }

    private static class RealtimeAlertFunction extends KeyedProcessFunction<String, UserBehaviorEvent, RealtimeAlert> {
        private transient MapState<String, Integer> actionCounts;
        private transient ValueState<Long> windowStart;

        @Override
        public void open(Configuration parameters) {
            actionCounts = getRuntimeContext().getMapState(new MapStateDescriptor<>("action_counts", String.class, Integer.class));
            windowStart = getRuntimeContext().getState(new ValueStateDescriptor<>("alert_window_start", Long.class));
        }

        @Override
        public void processElement(UserBehaviorEvent event, Context ctx, Collector<RealtimeAlert> out) throws Exception {
            long currentWindowStart = windowStart.value() == null ? event.getEventTime() : windowStart.value();
            if (event.getEventTime() - currentWindowStart > 5 * 60 * 1000L) {
                actionCounts.clear();
                currentWindowStart = event.getEventTime();
                windowStart.update(currentWindowStart);
            }

            String type = event.getEventType() == null ? "unknown" : event.getEventType();
            Integer count = actionCounts.get(type);
            count = count == null ? 1 : count + 1;
            actionCounts.put(type, count);

            if ("order".equals(type) && count >= 8) {
                out.collect(new RealtimeAlert(
                        UUID.randomUUID().toString(),
                        "high_frequency_order",
                        "P1",
                        event.getUserId() + ":" + event.getSkuId(),
                        "same user placed too many orders for the same sku in 5 minutes",
                        new Timestamp(event.getEventTime()),
                        count
                ));
            }

            if ("pay".equals(type) && "failed".equals(event.getPaymentStatus())) {
                Integer failed = actionCounts.get("pay_failed");
                failed = failed == null ? 1 : failed + 1;
                actionCounts.put("pay_failed", failed);
                if (failed >= 3) {
                    out.collect(new RealtimeAlert(
                            UUID.randomUUID().toString(),
                            "payment_failed_spike",
                            "P2",
                            event.getUserId() + ":" + event.getSkuId(),
                            "same user had abnormal payment failures for the same sku",
                            new Timestamp(event.getEventTime()),
                            failed
                    ));
                }
            }
        }
    }

    private static Long longValue(JsonNode data, String field) {
        JsonNode node = data == null ? null : data.get(field);
        return node == null || node.isNull() ? null : node.asLong();
    }

    private static String textValue(JsonNode data, String field, String defaultValue) {
        JsonNode node = data == null ? null : data.get(field);
        return node == null || node.isNull() ? defaultValue : node.asText();
    }

    private static BigDecimal decimalValue(JsonNode data, String field, BigDecimal defaultValue) {
        JsonNode node = data == null ? null : data.get(field);
        if (node == null || node.isNull()) {
            return defaultValue == null ? BigDecimal.ZERO : defaultValue;
        }
        return new BigDecimal(node.asText());
    }

    private static Long datetimeMillis(JsonNode data, String field, Long fallbackEpochSeconds) {
        JsonNode node = data == null ? null : data.get(field);
        if (node == null || node.isNull() || node.asText().isEmpty()) {
            return fallbackEpochSeconds == null ? System.currentTimeMillis() : fallbackEpochSeconds * 1000L;
        }
        String value = node.asText();
        try {
            return Timestamp.valueOf(value).getTime();
        } catch (IllegalArgumentException e) {
            return LocalDateTime.parse(value, DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
                    .atZone(ZoneId.systemDefault())
                    .toInstant()
                    .toEpochMilli();
        }
    }

    private static class JobConfig {
        String bootstrapServers = "localhost:9092";
        String behaviorTopic = "ods_user_behavior";
        String businessTopic = "topic_db";
        String groupId = "flink-ecommerce-realtime-warehouse";
        String starrocksUrl = "jdbc:mysql://localhost:9030/ecommerce_ads?useSSL=false&serverTimezone=Asia/Shanghai";
        String jdbcUser = "root";
        String jdbcPassword = "";
        int parallelism = 2;

        static JobConfig fromArgs(String[] args) {
            JobConfig config = new JobConfig();
            for (int i = 0; i < args.length - 1; i++) {
                if ("--bootstrap-servers".equals(args[i])) {
                    config.bootstrapServers = args[++i];
                } else if ("--behavior-topic".equals(args[i])) {
                    config.behaviorTopic = args[++i];
                } else if ("--business-topic".equals(args[i])) {
                    config.businessTopic = args[++i];
                } else if ("--group-id".equals(args[i])) {
                    config.groupId = args[++i];
                } else if ("--starrocks-url".equals(args[i])) {
                    config.starrocksUrl = args[++i];
                } else if ("--clickhouse-url".equals(args[i])) {
                    config.starrocksUrl = args[++i];
                } else if ("--jdbc-user".equals(args[i])) {
                    config.jdbcUser = args[++i];
                } else if ("--jdbc-password".equals(args[i])) {
                    config.jdbcPassword = args[++i];
                } else if ("--parallelism".equals(args[i])) {
                    config.parallelism = Integer.parseInt(args[++i]);
                }
            }
            return config;
        }
    }
}
