package com.kafkashield.consumer.processing;

/** The retry or DLT publish could not be confirmed. The source record must NOT be acknowledged. */
public class RoutingFailedException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public RoutingFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}
