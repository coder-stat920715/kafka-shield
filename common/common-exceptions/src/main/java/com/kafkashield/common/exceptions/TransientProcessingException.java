package com.kafkashield.common.exceptions;

/** Infrastructure or temporary failure (database down, timeout). Safe to retry. */
public class TransientProcessingException extends KafkaShieldException {

    private static final long serialVersionUID = 1L;

    public TransientProcessingException(String message, Throwable cause) {
        super("TRANSIENT_FAILURE", FailureType.TRANSIENT, message, cause);
    }
}
