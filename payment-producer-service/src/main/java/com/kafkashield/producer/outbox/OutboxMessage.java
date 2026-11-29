package com.kafkashield.producer.outbox;

import java.util.UUID;

/** A row to be inserted into outbox_event. headersJson is a JSON object of string headers. */
public record OutboxMessage(
        UUID eventId,
        UUID aggregateId,
        String topic,
        String partitionKey,
        byte[] payload,
        String headersJson) {
}
