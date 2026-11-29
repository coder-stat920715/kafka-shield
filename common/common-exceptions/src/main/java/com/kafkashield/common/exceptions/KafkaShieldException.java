package com.kafkashield.common.exceptions;

import java.util.Objects;

/** Base class for classified processing failures. */
public abstract class KafkaShieldException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final String code;
    private final FailureType failureType;

    protected KafkaShieldException(String code, FailureType failureType, String message, Throwable cause) {
        super(message, cause);
        this.code = Objects.requireNonNull(code, "code");
        this.failureType = Objects.requireNonNull(failureType, "failureType");
    }

    public String code() {
        return code;
    }

    public FailureType failureType() {
        return failureType;
    }
}
