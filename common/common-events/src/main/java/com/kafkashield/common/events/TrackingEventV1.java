package com.kafkashield.common.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Operational audit event published to payment-audit-events (ADR-005). Optional fields are null when not applicable.
 * Kafka key is eventId, so all events of one payment event are ordered.
 */
public record TrackingEventV1(
        UUID eventId,
        UUID paymentId,
        String correlationId,
        String traceId,
        String topic,
        Integer partition,
        Long offset,
        String consumerGroup,
        ProcessingStatus status,
        int retryCount,
        String exceptionType,
        String errorMessage,
        Instant producerTimestamp,
        Instant consumerTimestamp,
        Instant processingStartTimestamp,
        Instant processingEndTimestamp,
        Instant occurredAt,
        String retryTopic,
        String failureType,
        String replayId,
        Integer replayAttempt,
        String actor) {
}
