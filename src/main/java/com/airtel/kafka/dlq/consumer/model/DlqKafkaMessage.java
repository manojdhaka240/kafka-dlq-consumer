package com.airtel.kafka.dlq.consumer.model;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

public class DlqKafkaMessage {

    private MessageMetadata metadata;
    private JsonObject payload;

    public MessageMetadata getMetadata() {
        return metadata;
    }

    public void setMetadata(MessageMetadata metadata) {
        this.metadata = metadata;
    }

    public JsonObject getPayload() {
        return payload;
    }

    public void setPayload(JsonObject payload) {
        this.payload = payload;
    }

    public String getFirstTmDslState() {
        JsonArray states = payload.getAsJsonArray("tm_dsl_state");
        return states.get(0).getAsString();
    }

    public boolean hasTmDslState() {
        return payload != null
                && payload.has("tm_dsl_state")
                && payload.get("tm_dsl_state").isJsonArray();
    }
}
