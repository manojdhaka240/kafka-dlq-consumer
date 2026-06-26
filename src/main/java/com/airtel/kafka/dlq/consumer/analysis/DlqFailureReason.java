package com.airtel.kafka.dlq.consumer.analysis;

public enum DlqFailureReason {
    MISSING_SOURCE,
    MISSING_USER_KEY,
    MISSING_BOTH,
    VALID
}
