package com.kafkashield.common.events;

/** Lifecycle status of a payment event as seen by the consumer side. */
public enum ProcessingStatus {
    RECEIVED,
    PROCESSING,
    SUCCESS,
    FAILED,
    RETRY_PENDING,
    DLT,
    REPLAYED
}
