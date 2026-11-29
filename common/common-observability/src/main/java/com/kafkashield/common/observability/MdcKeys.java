package com.kafkashield.common.observability;

/** Logback MDC key names used in every service's JSON logs. */
public final class MdcKeys {

    public static final String TRACE_ID = "traceId";
    public static final String CORRELATION_ID = "correlationId";
    public static final String EVENT_ID = "eventId";
    public static final String PAYMENT_ID = "paymentId";

    private MdcKeys() {
    }
}
