package com.kafkashield.common.dto;

import java.util.Objects;

/** One validation problem for a request field. */
public record FieldViolation(String field, String message) {

    public FieldViolation {
        Objects.requireNonNull(field, "field");
        Objects.requireNonNull(message, "message");
    }
}
