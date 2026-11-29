package com.kafkashield.tracking.query;

import java.time.Instant;
import java.util.UUID;

public record SearchCriteria(UUID paymentId, String correlationId, String status, String topic, Instant from, Instant to) {
}
