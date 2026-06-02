package com.resume.realtime.model;

import java.math.BigDecimal;
import java.io.Serializable;
import java.sql.Timestamp;

public class BusinessTradeMinuteMetric implements Serializable {
    private static final long serialVersionUID = 1L;
    private Timestamp windowStart;
    private Timestamp windowEnd;
    private String channel;
    private String province;
    private BigDecimal gmv;
    private long orderCount;
    private long paidUserCount;
    private long paymentSuccessCount;
    private long couponUsedCount;
    private BigDecimal couponDiscountAmount;

    public BusinessTradeMinuteMetric() {
    }

    public BusinessTradeMinuteMetric(Timestamp windowStart, Timestamp windowEnd, String channel, String province,
                                     BigDecimal gmv, long orderCount, long paidUserCount, long paymentSuccessCount,
                                     long couponUsedCount, BigDecimal couponDiscountAmount) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.channel = channel;
        this.province = province;
        this.gmv = gmv;
        this.orderCount = orderCount;
        this.paidUserCount = paidUserCount;
        this.paymentSuccessCount = paymentSuccessCount;
        this.couponUsedCount = couponUsedCount;
        this.couponDiscountAmount = couponDiscountAmount;
    }

    public Timestamp getWindowStart() {
        return windowStart;
    }

    public Timestamp getWindowEnd() {
        return windowEnd;
    }

    public String getChannel() {
        return channel;
    }

    public String getProvince() {
        return province;
    }

    public BigDecimal getGmv() {
        return gmv;
    }

    public long getOrderCount() {
        return orderCount;
    }

    public long getPaidUserCount() {
        return paidUserCount;
    }

    public long getPaymentSuccessCount() {
        return paymentSuccessCount;
    }

    public long getCouponUsedCount() {
        return couponUsedCount;
    }

    public BigDecimal getCouponDiscountAmount() {
        return couponDiscountAmount;
    }
}
