package com.airtel.kafka.dlq.consumer.analysis;

import java.util.Map;

public class DlqAnalysisResult {

    private final DlqFailureReason failureReason;
    private final String source;
    private final String userKey;
    private final Map<String, String> attributes;
    private final boolean dlqCandidate;

    public DlqAnalysisResult(DlqFailureReason failureReason,
                             String source,
                             String userKey,
                             Map<String, String> attributes,
                             boolean dlqCandidate) {
        this.failureReason = failureReason;
        this.source = source;
        this.userKey = userKey;
        this.attributes = attributes;
        this.dlqCandidate = dlqCandidate;
    }

    public DlqFailureReason getFailureReason() {
        return failureReason;
    }

    public String getSource() {
        return source;
    }

    public String getUserKey() {
        return userKey;
    }

    public Map<String, String> getAttributes() {
        return attributes;
    }

    public boolean isDlqCandidate() {
        return dlqCandidate;
    }
}
