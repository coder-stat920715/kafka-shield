package com.kafkashield.producer.web.dto;

import java.time.Instant;
import java.util.UUID;

public record BulkJobResponse(
        UUID jobId,
        int requestedCount,
        int generatedCount,
        String status,
        String error,
        Instant createdAt,
        Instant updatedAt) {
}
