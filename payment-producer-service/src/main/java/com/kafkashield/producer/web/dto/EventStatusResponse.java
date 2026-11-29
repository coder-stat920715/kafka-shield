package com.kafkashield.producer.web.dto;

import java.time.Instant;
import java.util.UUID;

public record EventStatusResponse(
        UUID eventId,
        String topic,
        String partitionKey,
        String status,
        int attempts,
        String lastError,
        Instant createdAt,
        Instant publishedAt) {
}
