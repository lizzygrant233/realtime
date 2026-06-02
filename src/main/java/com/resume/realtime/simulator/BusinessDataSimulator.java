package com.resume.realtime.simulator;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

public class BusinessDataSimulator {
    private static final List<String> CHANNELS = Arrays.asList("app", "mini_program", "web", "douyin", "xiaohongshu");
    private static final List<String> PROVINCES = Arrays.asList("Guangdong", "Zhejiang", "Shanghai", "Beijing", "Sichuan", "Hubei", "Jiangsu");
    private static final List<Long> USER_IDS = Arrays.asList(1L, 2L, 3L, 4L, 5L);
    private static final List<Long> SKU_IDS = Arrays.asList(1001L, 1002L, 2001L, 2002L, 3001L, 3002L);
    private static final AtomicLong ORDER_SEQ = new AtomicLong(1_000_000L);
    private static final AtomicLong DETAIL_SEQ = new AtomicLong(2_000_000L);
    private static final AtomicLong PAYMENT_SEQ = new AtomicLong(3_000_000L);
    private static final AtomicLong COUPON_USE_SEQ = new AtomicLong(4_000_000L);

    public static void main(String[] args) throws Exception {
        String jdbcUrl = getArg(args, "--jdbc-url", "jdbc:mysql://localhost:3306/ecommerce?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true");
        String jdbcUser = getArg(args, "--jdbc-user", "root");
        String jdbcPassword = getArg(args, "--jdbc-password", "000000");
        int tps = Integer.parseInt(getArg(args, "--tps", "2"));
        long sleepMillis = Math.max(50L, 1000L / Math.max(1, tps));

        Class.forName("com.mysql.cj.jdbc.Driver");
        Random random = new Random();
        try (Connection conn = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword)) {
            conn.setAutoCommit(false);
            initSequences(conn);
            while (true) {
                writeOneOrder(conn, random);
                conn.commit();
                Thread.sleep(sleepMillis);
            }
        }
    }

    private static void initSequences(Connection conn) throws Exception {
        ORDER_SEQ.set(maxId(conn, "order_info", "order_id", ORDER_SEQ.get()));
        DETAIL_SEQ.set(maxId(conn, "order_detail", "detail_id", DETAIL_SEQ.get()));
        PAYMENT_SEQ.set(maxId(conn, "payment_info", "payment_id", PAYMENT_SEQ.get()));
        COUPON_USE_SEQ.set(maxId(conn, "coupon_use", "coupon_use_id", COUPON_USE_SEQ.get()));
    }

    private static long maxId(Connection conn, String table, String column, long defaultValue) throws Exception {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COALESCE(MAX(" + column + "), " + defaultValue + ") FROM " + table)) {
            if (rs.next()) {
                return Math.max(defaultValue, rs.getLong(1));
            }
            return defaultValue;
        }
    }

    private static void writeOneOrder(Connection conn, Random random) throws Exception {
        long orderId = ORDER_SEQ.incrementAndGet();
        long userId = pick(USER_IDS, random);
        long skuId = pick(SKU_IDS, random);
        int skuNum = random.nextInt(2) + 1;
        BigDecimal amount = priceOf(skuId).multiply(BigDecimal.valueOf(skuNum));
        String channel = pick(CHANNELS, random);
        String province = pick(PROVINCES, random);
        Timestamp now = Timestamp.valueOf(LocalDateTime.now());
        boolean useCoupon = random.nextDouble() < 0.35;
        BigDecimal discount = useCoupon ? new BigDecimal(random.nextInt(50) + 10).setScale(2) : BigDecimal.ZERO;
        BigDecimal payAmount = amount.subtract(discount).max(BigDecimal.ONE);
        boolean paySuccess = random.nextDouble() >= 0.08;

        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO order_info(order_id, user_id, order_amount, order_status, channel, province, create_time) VALUES (?, ?, ?, ?, ?, ?, ?)")) {
            ps.setLong(1, orderId);
            ps.setLong(2, userId);
            ps.setBigDecimal(3, amount);
            ps.setString(4, "CREATED");
            ps.setString(5, channel);
            ps.setString(6, province);
            ps.setTimestamp(7, now);
            ps.executeUpdate();
        }

        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO order_detail(detail_id, order_id, sku_id, sku_num, split_amount, create_time) VALUES (?, ?, ?, ?, ?, ?)")) {
            ps.setLong(1, DETAIL_SEQ.incrementAndGet());
            ps.setLong(2, orderId);
            ps.setLong(3, skuId);
            ps.setInt(4, skuNum);
            ps.setBigDecimal(5, amount);
            ps.setTimestamp(6, now);
            ps.executeUpdate();
        }

        if (useCoupon) {
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO coupon_use(coupon_use_id, coupon_id, user_id, order_id, discount_amount, use_status, get_time, used_time) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")) {
                ps.setLong(1, COUPON_USE_SEQ.incrementAndGet());
                ps.setLong(2, random.nextInt(5) + 1L);
                ps.setLong(3, userId);
                ps.setLong(4, orderId);
                ps.setBigDecimal(5, discount);
                ps.setString(6, "USED");
                ps.setTimestamp(7, Timestamp.valueOf(LocalDateTime.now().minusMinutes(random.nextInt(30) + 1L)));
                ps.setTimestamp(8, now);
                ps.executeUpdate();
            }
        }

        Timestamp callbackTime = Timestamp.valueOf(LocalDateTime.now().plusSeconds(random.nextInt(3) + 1L));
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO payment_info(payment_id, order_id, user_id, payment_amount, payment_channel, payment_status, create_time, callback_time) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")) {
            ps.setLong(1, PAYMENT_SEQ.incrementAndGet());
            ps.setLong(2, orderId);
            ps.setLong(3, userId);
            ps.setBigDecimal(4, payAmount);
            ps.setString(5, random.nextDouble() < 0.7 ? "alipay" : "wechat");
            ps.setString(6, paySuccess ? "success" : "failed");
            ps.setTimestamp(7, now);
            ps.setTimestamp(8, callbackTime);
            ps.executeUpdate();
        }

        try (PreparedStatement ps = conn.prepareStatement("UPDATE order_info SET order_status = ? WHERE order_id = ?")) {
            ps.setString(1, paySuccess ? "PAID" : "PAY_FAILED");
            ps.setLong(2, orderId);
            ps.executeUpdate();
        }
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
