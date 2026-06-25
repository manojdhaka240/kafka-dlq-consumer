package com.airtel.kafka.dlq.consumer.analysis;

public class DlqAnalysisResult {

    private final DlqFailureReason failureReason;
    private final String source;
    private final String userKey;
    private final String tmDslState;
    private final boolean dlqCandidate;

    public DlqAnalysisResult(DlqFailureReason failureReason,
                             String source,
                             String userKey,
                             String tmDslState,
                             boolean dlqCandidate) {
        this.failureReason = failureReason;
        this.source = source;
        this.userKey = userKey;
        this.tmDslState = tmDslState;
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

    public String getTmDslState() {
        return tmDslState;
    }

    public boolean isDlqCandidate() {
        return dlqCandidate;
    }
}
