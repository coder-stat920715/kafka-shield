package com.kafkashield.common.exceptions;

/** Validation, business or deserialization failure. Retrying cannot succeed. */
public class PermanentProcessingException extends KafkaShieldException {

    private static final long serialVersionUID = 1L;

    public PermanentProcessingException(String code, String message, Throwable cause) {
        super(code, FailureType.PERMANENT, message, cause);
    }

    public PermanentProcessingException(String code, String message) {
        this(code, message, null);
    }
}
