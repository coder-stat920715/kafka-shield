package com.kafkashield.producer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "kafkashield.producer")
public record ProducerProperties(
        String topic,
        PartitionKeyStrategy partitionKey,
        int outboxBatchSize,
        long outboxPollIntervalMs,
        long outboxSendTimeoutMs,
        boolean outboxRelayEnabled,
        int bulkChunkSize,
        int bulkMaxCount,
        int idempotencyTtlHours) {
}
