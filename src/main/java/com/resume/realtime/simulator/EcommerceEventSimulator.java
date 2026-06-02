package com.resume.realtime.simulator;

import com.resume.realtime.common.JsonUtil;
import com.resume.realtime.model.UserBehaviorEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

public class EcommerceEventSimulator {
    private static final List<String> CHANNELS = Arrays.asList("app", "mini_program", "web", "douyin", "xiaohongshu");
    private static final List<String> PROVINCES = Arrays.asList("Guangdong", "Zhejiang", "Shanghai", "Beijing", "Sichuan", "Hubei", "Jiangsu");
    private static final List<String> DEVICES = Arrays.asList("ios", "android", "pc");
    private static final List<Long> SKU_IDS = Arrays.asList(1001L, 1002L, 2001L, 2002L, 3001L, 3002L);
    private static final List<Long> PROMO_SKU_IDS = Arrays.asList(1001L, 2002L, 3001L);
    private static final AtomicLong EVENT_SEQ = new AtomicLong(1);
    private static final AtomicLong ORDER_SEQ = new AtomicLong(900000);
    private static final AtomicLong PAYMENT_SEQ = new AtomicLong(800000);

    public static void main(String[] args) throws Exception {
        String bootstrapServers = getArg(args, "--bootstrap-servers", "localhost:9092");
        String topic = getArg(args, "--topic", "ods_user_behavior");
        int eventsPerSecond = Integer.parseInt(getArg(args, "--eps", "20"));

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "20");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        Random random = new Random();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            long sleepMillis = Math.max(10, 1000L / Math.max(1, eventsPerSecond));
            while (true) {
                for (UserBehaviorEvent event : nextJourney(random)) {
                    ProducerRecord<String, String> record =
                            new ProducerRecord<>(topic, event.getUserId().toString(), JsonUtil.toJson(event));
                    producer.send(record);

                    if (random.nextDouble() < 0.015) {
                        producer.send(record);
                    }
                }
                producer.flush();
                Thread.sleep(sleepMillis);
            }
        }
    }

    private static List<UserBehaviorEvent> nextJourney(Random random) {
        long now = System.currentTimeMillis();
        long userId = random.nextInt(5000) + 1L;
        String sessionId = UUID.randomUUID().toString();
        String traceId = UUID.randomUUID().toString();
        String channel = pick(CHANNELS, random);
        String province = pick(PROVINCES, random);
        String device = pick(DEVICES, random);
        long skuId = pickSku(random);
        long categoryId = categoryOf(skuId);
        String pageId = random.nextDouble() < 0.7 ? "sku_detail" : "search_result";

        UserBehaviorEvent expose = base("expose", userId, sessionId, skuId, categoryId, pageId, channel, province, device, now, traceId);
        UserBehaviorEvent click = base("click", userId, sessionId, skuId, categoryId, "sku_detail", channel, province, device, jitter(now + 500, random), traceId);
        UserBehaviorEvent cart = base("cart", userId, sessionId, skuId, categoryId, "cart", channel, province, device, jitter(now + 1600, random), traceId);

        if (random.nextDouble() > buyProbability()) {
            return Arrays.asList(expose, click, cart);
        }

        long orderId = ORDER_SEQ.incrementAndGet();
        BigDecimal amount = priceOf(skuId).multiply(BigDecimal.valueOf(random.nextInt(2) + 1L));
        UserBehaviorEvent order = base("order", userId, sessionId, skuId, categoryId, "order_submit", channel, province, device, jitter(now + 2600, random), traceId);
        order.setOrderId(orderId);
        order.setAmount(amount);

        long payDelay = (random.nextInt(10) + 1L) * 60_000L;
        UserBehaviorEvent pay = base("pay", userId, sessionId, skuId, categoryId, "payment", channel, province, device, jitter(now + 2600 + payDelay, random), traceId);
        pay.setOrderId(orderId);
        pay.setPaymentId(PAYMENT_SEQ.incrementAndGet());
        pay.setAmount(amount);
        pay.setPaymentStatus(random.nextDouble() < paymentFailProbability() ? "failed" : "success");
        return Arrays.asList(expose, click, cart, order, pay);
    }

    private static UserBehaviorEvent base(String type, long userId, String sessionId, long skuId, long categoryId,
                                          String pageId, String channel, String province, String device,
                                          long eventTime, String traceId) {
        UserBehaviorEvent event = new UserBehaviorEvent();
        event.setEventId("evt-" + EVENT_SEQ.getAndIncrement());
        event.setUserId(userId);
        event.setSessionId(sessionId);
        event.setEventType(type);
        event.setSkuId(skuId);
        event.setCategoryId(categoryId);
        event.setPageId(pageId);
        event.setChannel(channel);
        event.setProvince(province);
        event.setDeviceType(device);
        event.setEventTime(eventTime);
        event.setTraceId(traceId);
        return event;
    }

    private static long jitter(long baseTime, Random random) {
        double r = random.nextDouble();
        if (r < 0.04) {
            return baseTime - (random.nextInt(90) + 10L) * 1000L;
        }
        if (r < 0.06) {
            return baseTime - (random.nextInt(15) + 6L) * 60_000L;
        }
        return baseTime + random.nextInt(1500);
    }

    private static double buyProbability() {
        int hour = LocalDateTime.now(ZoneId.systemDefault()).getHour();
        if (hour >= 20 && hour <= 23) {
            return 0.42;
        }
        if (hour >= 9 && hour <= 18) {
            return 0.22;
        }
        return 0.12;
    }

    private static double paymentFailProbability() {
        int minute = LocalDateTime.now(ZoneId.systemDefault()).getMinute();
        return minute >= 45 && minute <= 50 ? 0.25 : 0.05;
    }

    private static long pickSku(Random random) {
        if (random.nextDouble() < 0.45) {
            return pick(PROMO_SKU_IDS, random);
        }
        return pick(SKU_IDS, random);
    }

    private static long categoryOf(long skuId) {
        if (skuId == 1001L) {
            return 101L;
        }
        if (skuId == 1002L) {
            return 102L;
        }
        if (skuId == 2001L) {
            return 201L;
        }
        if (skuId == 2002L) {
            return 202L;
        }
        if (skuId == 3001L) {
            return 301L;
        }
        return 302L;
    }

    private static BigDecimal priceOf(long skuId) {
        if (skuId == 1001L) {
            return new BigDecimal("3999.00");
        }
        if (skuId == 1002L) {
            return new BigDecimal("5299.00");
        }
        if (skuId == 2001L) {
            return new BigDecimal("239.00");
        }
        if (skuId == 2002L) {
            return new BigDecimal("499.00");
        }
        if (skuId == 3001L) {
            return new BigDecimal("89.00");
        }
        return new BigDecimal("69.00");
    }

    private static <T> T pick(List<T> values, Random random) {
        return values.get(random.nextInt(values.size()));
    }

    private static String getArg(String[] args, String name, String defaultValue) {
        for (int i = 0; i < args.length - 1; i++) {
            if (name.equals(args[i])) {
                return args[i + 1];
            }
        }
        return defaultValue;
    }
}
