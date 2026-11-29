package com.kafkashield.consumer.processing;

import java.time.Instant;

/** Where a record came from and its lineage headers. */
public record ProcessingContext(
        String topic,
        int partition,
        long offset,
        String consumerGroup,
        String correlationId,
        String traceId,
        int retryAttempt,
        int replayCount,
        Instant producerTimestamp,
        Instant consumerTimestamp) {
}
