package com.kafkashield.common.events;

/** Names of custom Kafka headers. Trace context itself uses the W3C "traceparent" header. */
public final class EventHeaders {

    public static final String EVENT_ID = "x-event-id";
    public static final String PAYMENT_ID = "x-payment-id";
    public static final String CORRELATION_ID = "x-correlation-id";
    public static final String SCHEMA_VERSION = "x-schema-version";
    public static final String PRODUCED_AT = "x-produced-at";
    public static final String RETRY_ATTEMPT = "x-retry-attempt";
    public static final String RETRY_NOT_BEFORE = "x-retry-not-before";
    public static final String REPLAY_COUNT = "x-replay-count";
    public static final String FAILURE_TYPE = "x-failure-type";
    public static final String ORIGINAL_TOPIC = "x-original-topic";
    public static final String ORIGINAL_PARTITION = "x-original-partition";
    public static final String ORIGINAL_OFFSET = "x-original-offset";
    public static final String EXCEPTION_CLASS = "x-exception-class";
    public static final String EXCEPTION_MESSAGE = "x-exception-message";
    public static final String EVENT_ID_SYNTHETIC = "x-event-id-synthetic";

    private EventHeaders() {
    }
}
