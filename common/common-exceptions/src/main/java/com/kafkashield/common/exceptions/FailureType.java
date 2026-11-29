package com.kafkashield.common.exceptions;

/** Drives retry behaviour: transient failures may be retried, permanent ones go straight to the DLT. */
public enum FailureType {
    TRANSIENT,
    PERMANENT
}
