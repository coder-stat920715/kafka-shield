package com.kafkashield.producer.web.dto;

/** Counters are since process start; pending figures are read from the database at request time. */
public record ProducerMetricsResponse(
        double publishedSinceStart,
        double publishFailuresSinceStart,
        long pendingOutboxEvents,
        double oldestPendingAgeSeconds) {
}
