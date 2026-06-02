package com.resume.realtime.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;

public class MaxwellRecord implements Serializable {
    private static final long serialVersionUID = 1L;
    private String database;
    private String table;
    private String type;
    private Long ts;
    private JsonNode data;
    private JsonNode old;

    public MaxwellRecord() {
    }

    public String getDatabase() {
        return database;
    }

    public void setDatabase(String database) {
        this.database = database;
    }

    public String getTable() {
        return table;
    }

    public void setTable(String table) {
        this.table = table;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public Long getTs() {
        return ts;
    }

    public void setTs(Long ts) {
        this.ts = ts;
    }

    public JsonNode getData() {
        return data;
    }

    public void setData(JsonNode data) {
        this.data = data;
    }

    public JsonNode getOld() {
        return old;
    }

    public void setOld(JsonNode old) {
        this.old = old;
    }
}
