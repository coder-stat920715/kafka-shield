package com.kafkashield.tracking.query;

import java.time.Instant;

/** kind is PROCESSING, RETRY, DLT or REPLAY. */
public record HistoryEntry(String kind, Instant occurredAt, String status, String topic, String exceptionType,
                           String errorMessage, String detail) {
}
