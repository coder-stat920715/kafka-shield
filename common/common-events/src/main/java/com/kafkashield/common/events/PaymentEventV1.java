package com.kafkashield.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Payment event, schema version 1. Serialized as JSON until Avro/Schema Registry is wired in (see Phase 5 notes). */
public record PaymentEventV1(
        UUID eventId,
        UUID paymentId,
        String payerAccountId,
        String payeeAccountId,
        BigDecimal amount,
        String currency,
        Instant createdAt,
        int schemaVersion) {

    public static final int SCHEMA_VERSION = 1;
}
