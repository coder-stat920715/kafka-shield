package com.kafkashield.common.dto;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Consistent error body returned by every KafkaShield REST API. */
public record ErrorResponse(
        Instant timestamp,
        int status,
        String code,
        String message,
        String path,
        String correlationId,
        List<FieldViolation> violations) {

    public ErrorResponse {
        Objects.requireNonNull(timestamp, "timestamp");
        Objects.requireNonNull(code, "code");
        Objects.requireNonNull(message, "message");
        violations = violations == null ? List.of() : List.copyOf(violations);
    }

    public static ErrorResponse of(int status, String code, String message, String path, String correlationId) {
        return new ErrorResponse(Instant.now(), status, code, message, path, correlationId, List.of());
    }
}
