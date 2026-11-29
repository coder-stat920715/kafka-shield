package com.kafkashield.consumer.processing;

public enum FailureClass {
    /** Retrying cannot succeed (validation, malformed payload, business rule). Goes straight to the DLT. */
    PERMANENT,
    /** May succeed later. Goes through the retry topics, then the DLT. */
    TRANSIENT,
    /** Database unreachable. Does not consume retry budget; the consumer backs off and re-reads the record. */
    INFRASTRUCTURE
}
