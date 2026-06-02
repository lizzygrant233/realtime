package com.resume.realtime.model;

import java.sql.Timestamp;

public class RealtimeAlert {
    private String alertId;
    private String alertType;
    private String alertLevel;
    private String objectId;
    private String description;
    private Timestamp eventTime;
    private double metricValue;

    public RealtimeAlert() {
    }

    public RealtimeAlert(String alertId, String alertType, String alertLevel, String objectId,
                         String description, Timestamp eventTime, double metricValue) {
        this.alertId = alertId;
        this.alertType = alertType;
        this.alertLevel = alertLevel;
        this.objectId = objectId;
        this.description = description;
        this.eventTime = eventTime;
        this.metricValue = metricValue;
    }

    public String getAlertId() {
        return alertId;
    }

    public String getAlertType() {
        return alertType;
    }

    public String getAlertLevel() {
        return alertLevel;
    }

    public String getObjectId() {
        return objectId;
    }

    public String getDescription() {
        return description;
    }

    public Timestamp getEventTime() {
        return eventTime;
    }

    public double getMetricValue() {
        return metricValue;
    }
}
