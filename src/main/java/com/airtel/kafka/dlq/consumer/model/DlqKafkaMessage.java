package com.airtel.kafka.dlq.consumer.model;

import com.google.gson.JsonElement;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

public class DlqKafkaMessage {

    private MessageMetadata metadata;
    private Map<String, JsonElement> attributes = new LinkedHashMap<>();

    public MessageMetadata getMetadata() {
        return metadata;
    }

    public void setMetadata(MessageMetadata metadata) {
        this.metadata = metadata;
    }

    public Map<String, JsonElement> getAttributes() {
        return attributes;
    }

    public void setAttributes(Map<String, JsonElement> attributes) {
        this.attributes = attributes;
    }

    public JsonElement getAttribute(String key) {
        return attributes.get(key);
    }

    public boolean hasAttribute(String key) {
        return attributes.containsKey(key);
    }

    public Map<String, JsonElement> getAttributesView() {
        return Collections.unmodifiableMap(attributes);
    }
}
