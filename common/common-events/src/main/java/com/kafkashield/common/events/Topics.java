package com.kafkashield.common.events;

/** Kafka topic names (see architecture ADR-002 and ADR-003). */
public final class Topics {

    public static final String PAYMENT_EVENTS = "payment-events";
    public static final String RETRY_1S = "payment-events-retry-1s";
    public static final String RETRY_5S = "payment-events-retry-5s";
    public static final String RETRY_30S = "payment-events-retry-30s";
    public static final String DLT = "payment-events-dlt";
    public static final String AUDIT_EVENTS = "payment-audit-events";
    public static final String NOTIFICATION_EVENTS = "payment-notification-events";

    private Topics() {
    }
}
