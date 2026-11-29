package com.kafkashield.consumer.config;

import java.math.BigDecimal;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "kafkashield.consumer")
public record ConsumerProperties(
        String mode,
        String mainTopic,
        List<String> retryTopics,
        List<Long> retryDelaysMs,
        String dltTopic,
        String auditTopic,
        int concurrency,
        int retryConcurrency,
        long publishTimeoutMs,
        long infraBackoffMs,
        BigDecimal initialBalance,
        int auditBatchSize,
        long auditPollIntervalMs,
        boolean auditRelayEnabled) {

    public ConsumerProperties {
        if (retryTopics.size() != retryDelaysMs.size()) {
            throw new IllegalArgumentException("retry-topics and retry-delays-ms must have the same length");
        }
        retryTopics = List.copyOf(retryTopics);
        retryDelaysMs = List.copyOf(retryDelaysMs);
    }
}
