package com.airtel.kafka.dlq.consumer.analysis;

import com.airtel.kafka.dlq.consumer.model.DlqKafkaMessage;
import com.airtel.kafka.dlq.consumer.model.MessageMetadata;
import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Analyzes DLQ Kafka messages.
 *
 * Fixed structure:
 * <pre>
 * "metadata": {
 *   "source": "...",
 *   "userKey": "..."
 * }
 * </pre>
 *
 * Plus N additional top-level key-value pairs (e.g. tm_dsl_state, plan_type, etc.).
 */
public class DlqMessageAnalyzer {

    private static final String METADATA_KEY = "metadata";

    private static final Logger log = LoggerFactory.getLogger(DlqMessageAnalyzer.class);

    private final Gson gson = new Gson();
    private final DlqAnalysisSummary summary = new DlqAnalysisSummary();

    public DlqAnalysisResult analyze(String rawMessage) {
        DlqKafkaMessage message = parseMessage(rawMessage);
        MessageMetadata metadata = message.getMetadata();

        String source = null;
        String userKey = null;
        if (metadata != null) {
            source = metadata.getSource();
            userKey = metadata.getUserKey();
        }
        boolean dlqCandidate = isDlqCandidate(source, userKey);
        DlqFailureReason reason = resolveFailureReason(source, userKey);
        Map<String, String> attributes = extractAttributes(message);

        DlqAnalysisResult result = new DlqAnalysisResult(reason, source, userKey, attributes, dlqCandidate);
        summary.record(result);

        log.info("DLQ analysis: reason={}, source={}, dlqCandidate={}",
                reason, source, dlqCandidate);
        log.debug("DLQ analysis details: userKey={}, attributes={}", userKey, attributes);

        return result;
    }

    public DlqAnalysisSummary getSummary() {
        return summary;
    }

    public void printSummary() {
        log.info("DLQ analysis summary: {}", summary);
    }

    private DlqKafkaMessage parseMessage(String rawMessage) {
        try {
            JsonObject root = gson.fromJson(rawMessage, JsonObject.class);
            DlqKafkaMessage message = new DlqKafkaMessage();
            message.setMetadata(gson.fromJson(root.get(METADATA_KEY), MessageMetadata.class));

            Map<String, JsonElement> attributes = new LinkedHashMap<>();
            for (String key : root.keySet()) {
                if (!METADATA_KEY.equals(key)) {
                    attributes.put(key, root.get(key));
                }
            }
            message.setAttributes(attributes);
            return message;
        } catch (Exception e) {
            log.error("Failed to parse message: {}", rawMessage, e);
            DlqKafkaMessage message = new DlqKafkaMessage();
            message.setMetadata(null);
            message.setAttributes(new LinkedHashMap<>());
            return message;
        }
    }

    /**
     * DLQ records are those where source OR userKey is null.
     */
    private boolean isDlqCandidate(String source, String userKey) {
        return source == null || userKey == null;
    }

    private DlqFailureReason resolveFailureReason(String source, String userKey) {
        boolean sourceMissing = source == null;
        boolean userKeyMissing = userKey == null;

        if (sourceMissing && userKeyMissing) {
            return DlqFailureReason.MISSING_BOTH;
        }
        if (sourceMissing) {
            return DlqFailureReason.MISSING_SOURCE;
        }
        if (userKeyMissing) {
            return DlqFailureReason.MISSING_USER_KEY;
        }
        return DlqFailureReason.VALID;
    }

    private Map<String, String> extractAttributes(DlqKafkaMessage message) {
        Map<String, String> result = new LinkedHashMap<>();
        for (Map.Entry<String, JsonElement> entry : message.getAttributes().entrySet()) {
            result.put(entry.getKey(), stringifyValue(entry.getValue()));
        }
        return result;
    }

    private String stringifyValue(JsonElement element) {
        if (element.isJsonArray()) {
            JsonArray array = element.getAsJsonArray();
            return array.get(0).getAsString();
        }
        if (element.isJsonNull()) {
            return null;
        }
        return element.getAsString();
    }
}
