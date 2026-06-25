package com.airtel.kafka.dlq.consumer.model;

public class MessageMetadata {

    private String source;
    private String userKey;

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getUserKey() {
        return userKey;
    }

    public void setUserKey(String userKey) {
        this.userKey = userKey;
    }
}
