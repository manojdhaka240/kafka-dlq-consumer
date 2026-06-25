package com.airtel.kafka.dlq.consumer.analysis;

import com.airtel.kafka.dlq.consumer.model.DlqKafkaMessage;
import com.airtel.kafka.dlq.consumer.model.MessageMetadata;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Analyzes DLQ Kafka messages where metadata.source or metadata.userKey is absent.
 *
 * Expected payload shape:
 * <pre>
 * {
 *   "metadata": { "source": "...", "userKey": "..." },
 *   "tm_dsl_state": ["Rajasthan"]
 * }
 * </pre>
 */
public class DlqMessageAnalyzer {

    private static final Logger log = LoggerFactory.getLogger(DlqMessageAnalyzer.class);

    private final Gson gson = new Gson();
    private final DlqAnalysisSummary summary = new DlqAnalysisSummary();

    public DlqAnalysisResult analyze(String rawMessage) {
        DlqKafkaMessage message = parseMessage(rawMessage);
        MessageMetadata metadata = message.getMetadata();

        String source = metadata.getSource();
        String userKey = metadata.getUserKey();
        boolean dlqCandidate = isDlqCandidate(source, userKey);
        DlqFailureReason reason = resolveFailureReason(source, userKey);
        String state = extractState(message);

        DlqAnalysisResult result = new DlqAnalysisResult(reason, source, userKey, state, dlqCandidate);
        summary.record(result);

        log.info("DLQ analysis: reason={}, source={}, userKey={}, state={}, dlqCandidate={}",
                reason, source, userKey, state, dlqCandidate);

        return result;
    }

    public DlqAnalysisSummary getSummary() {
        return summary;
    }

    public void printSummary() {
        log.info("DLQ analysis summary: {}", summary);
    }

    private DlqKafkaMessage parseMessage(String rawMessage) {
        JsonObject root = gson.fromJson(rawMessage, JsonObject.class);
        DlqKafkaMessage message = new DlqKafkaMessage();
        message.setMetadata(gson.fromJson(root.get("metadata"), MessageMetadata.class));
        message.setPayload(root);
        return message;
    }

    /**
     * DLQ records are those where source OR userKey is null.
     */
    private boolean isDlqCandidate(String source, String userKey) {
        return source == null && userKey == null;
    }

    private DlqFailureReason resolveFailureReason(String source, String userKey) {
        boolean sourceMissing = source == null;
        boolean userKeyMissing = userKey == null;

        if (sourceMissing && userKeyMissing) {
            return DlqFailureReason.MISSING_BOTH;
        }
        if (sourceMissing) {
            return DlqFailureReason.MISSING_USER_KEY;
        }
        if (userKeyMissing) {
            return DlqFailureReason.MISSING_SOURCE;
        }
        return DlqFailureReason.VALID;
    }

    private String extractState(DlqKafkaMessage message) {
        if (!message.hasTmDslState()) {
            return null;
        }
        return message.getFirstTmDslState();
    }
}
