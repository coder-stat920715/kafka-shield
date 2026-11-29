package com.kafkashield.recovery.dlt;

import java.time.Instant;
import java.util.UUID;

public record DltRecord(
        UUID dltRecordId,
        UUID eventId,
        UUID paymentId,
        String status,
        String originalTopic,
        int originalPartition,
        long originalOffset,
        String dltTopic,
        int dltPartition,
        long dltOffset,
        String failureType,
        String exceptionType,
        String errorMessage,
        int replayCount,
        Instant firstSeenAt,
        Instant lastUpdatedAt) {
}
