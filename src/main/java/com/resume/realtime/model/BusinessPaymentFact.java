package com.resume.realtime.model;

import java.math.BigDecimal;
import java.io.Serializable;

public class BusinessPaymentFact implements Serializable {
    private static final long serialVersionUID = 1L;
    private Long orderId;
    private Long userId;
    private String channel;
    private String province;
    private BigDecimal paymentAmount;
    private Long paymentTime;
    private BigDecimal couponDiscountAmount;
    private boolean couponUsed;

    public BusinessPaymentFact() {
    }

    public BusinessPaymentFact(Long orderId, Long userId, String channel, String province,
                               BigDecimal paymentAmount, Long paymentTime,
                               BigDecimal couponDiscountAmount, boolean couponUsed) {
        this.orderId = orderId;
        this.userId = userId;
        this.channel = channel;
        this.province = province;
        this.paymentAmount = paymentAmount;
        this.paymentTime = paymentTime;
        this.couponDiscountAmount = couponDiscountAmount;
        this.couponUsed = couponUsed;
    }

    public Long getOrderId() {
        return orderId;
    }

    public Long getUserId() {
        return userId;
    }

    public String getChannel() {
        return channel;
    }

    public String getProvince() {
        return province;
    }

    public BigDecimal getPaymentAmount() {
        return paymentAmount;
    }

    public Long getPaymentTime() {
        return paymentTime;
    }

    public BigDecimal getCouponDiscountAmount() {
        return couponDiscountAmount;
    }

    public boolean isCouponUsed() {
        return couponUsed;
    }
}
