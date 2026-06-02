package com.resume.realtime.model;

import java.sql.Timestamp;

public class TrafficMinuteMetric {
    private Timestamp windowStart;
    private Timestamp windowEnd;
    private String channel;
    private String pageId;
    private long pv;
    private long uv;
    private long clickCount;
    private long cartCount;
    private long favoriteCount;

    public TrafficMinuteMetric() {
    }

    public TrafficMinuteMetric(Timestamp windowStart, Timestamp windowEnd, String channel, String pageId,
                               long pv, long uv, long clickCount, long cartCount, long favoriteCount) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.channel = channel;
        this.pageId = pageId;
        this.pv = pv;
        this.uv = uv;
        this.clickCount = clickCount;
        this.cartCount = cartCount;
        this.favoriteCount = favoriteCount;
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

    public String getPageId() {
        return pageId;
    }

    public long getPv() {
        return pv;
    }

    public long getUv() {
        return uv;
    }

    public long getClickCount() {
        return clickCount;
    }

    public long getCartCount() {
        return cartCount;
    }

    public long getFavoriteCount() {
        return favoriteCount;
    }
}
