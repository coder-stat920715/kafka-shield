package com.kafkashield.tracking.query;

import java.time.Instant;
import java.util.UUID;

public record MessageView(
        UUID eventId,
        UUID paymentId,
        String correlationId,
        String traceId,
        String topic,
        Integer partition,
        Long offset,
        String consumerGroup,
        Instant producerTimestamp,
        Instant consumerTimestamp,
        Instant processingStartTimestamp,
        Instant processingEndTimestamp,
        String processingStatus,
        int retryCount,
        String exceptionType,
        String errorMessage,
        Instant lastUpdatedTimestamp) {
}
