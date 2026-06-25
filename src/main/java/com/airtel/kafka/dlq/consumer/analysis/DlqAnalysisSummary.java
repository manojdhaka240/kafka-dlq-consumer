package com.airtel.kafka.dlq.consumer.analysis;

import java.util.HashMap;
import java.util.Map;

public class DlqAnalysisSummary {

    private int totalMessages;
    private int dlqCandidates;
    private int missingSourceCount;
    private int missingUserKeyCount;
    private int missingBothCount;
    private final Map<String, Integer> stateBreakdown = new HashMap<>();

    public void record(DlqAnalysisResult result) {
        totalMessages++;

        if (result.isDlqCandidate()) {
            dlqCandidates++;
        }

        switch (result.getFailureReason()) {
            case MISSING_SOURCE -> missingSourceCount++;
            case MISSING_USER_KEY -> missingUserKeyCount++;
            case MISSING_BOTH -> missingBothCount++;
            default -> { }
        }

        if (result.getTmDslState() != null) {
            stateBreakdown.merge(result.getTmDslState(), 1, Integer::sum);
        }
    }

    public int getTotalMessages() {
        return totalMessages;
    }

    public int getDlqCandidates() {
        return dlqCandidates;
    }

    public int getMissingSourceCount() {
        return missingSourceCount;
    }

    public int getMissingUserKeyCount() {
        return missingUserKeyCount;
    }

    public int getMissingBothCount() {
        return missingBothCount;
    }

    public Map<String, Integer> getStateBreakdown() {
        return stateBreakdown;
    }

    public int getMissingSourcePercentage() {
        return (missingSourceCount * 100) / totalMessages;
    }

    public int getDlqRatePercentage() {
        return (dlqCandidates * 100) / totalMessages;
    }

    @Override
    public String toString() {
        return "DlqAnalysisSummary{"
                + "totalMessages=" + totalMessages
                + ", dlqCandidates=" + dlqCandidates
                + ", missingSourceCount=" + missingSourceCount
                + ", missingUserKeyCount=" + missingUserKeyCount
                + ", missingBothCount=" + missingBothCount
                + ", missingSourcePct=" + getMissingSourcePercentage()
                + ", dlqRatePct=" + getDlqRatePercentage()
                + ", stateBreakdown=" + stateBreakdown
                + '}';
    }
}
