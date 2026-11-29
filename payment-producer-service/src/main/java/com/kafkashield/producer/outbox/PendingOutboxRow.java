package com.kafkashield.producer.outbox;

import java.util.UUID;

/** An unpublished outbox row read by the relay. */
public record PendingOutboxRow(
        UUID eventId,
        UUID aggregateId,
        String topic,
        String partitionKey,
        byte[] payload,
        String headersJson) {
}
