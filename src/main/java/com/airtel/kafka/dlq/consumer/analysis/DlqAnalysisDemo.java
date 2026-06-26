package com.airtel.kafka.dlq.consumer.analysis;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Offline runner for validating DLQ analysis against sample payloads.
 */
public class DlqAnalysisDemo {

    private static final Logger log = LoggerFactory.getLogger(DlqAnalysisDemo.class);

    public static void main(String[] args) {
        DlqMessageAnalyzer analyzer = new DlqMessageAnalyzer();

        analyze(analyzer, """
                {
                  "metadata": {
                    "source": "cdp_ucm_mart.ucm_profile_fs_kpis",
                    "userKey": "9024385536"
                  },
                  "tm_dsl_state": ["Rajasthan"],
                  "plan_type": "postpaid",
                  "lob": "mobile"
                }
                """);

        analyze(analyzer, """
                {
                  "metadata": {
                    "source": null,
                    "userKey": "9024385536"
                  },
                  "tm_dsl_state": ["Rajasthan"],
                  "circle": "RJ"
                }
                """);

        analyze(analyzer, """
                {
                  "metadata": {
                    "source": "cdp_ucm_mart.ucm_profile_fs_kpis",
                    "userKey": null
                  },
                  "tm_dsl_state": ["Delhi"],
                  "segment": "premium"
                }
                """);

        analyze(analyzer, """
                {
                  "metadata": {
                    "source": null,
                    "userKey": null
                  },
                  "tm_dsl_state": [],
                  "status": "inactive"
                }
                """);

        analyzer.printSummary();
    }

    private static void analyze(DlqMessageAnalyzer analyzer, String payload) {
        try {
            analyzer.analyze(payload);
        } catch (Exception e) {
            log.error("Failed to analyze payload: {}", payload, e);
        }
    }
}
