package com.resume.realtime.model;

import java.math.BigDecimal;
import java.sql.Timestamp;

public class TradeMinuteMetric {
    private Timestamp windowStart;
    private Timestamp windowEnd;
    private String channel;
    private String province;
    private BigDecimal gmv;
    private long orderCount;
    private long paidUserCount;
    private long paymentSuccessCount;

    public TradeMinuteMetric() {
    }

    public TradeMinuteMetric(Timestamp windowStart, Timestamp windowEnd, String channel, String province,
                             BigDecimal gmv, long orderCount, long paidUserCount, long paymentSuccessCount) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.channel = channel;
        this.province = province;
        this.gmv = gmv;
        this.orderCount = orderCount;
        this.paidUserCount = paidUserCount;
        this.paymentSuccessCount = paymentSuccessCount;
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
}
