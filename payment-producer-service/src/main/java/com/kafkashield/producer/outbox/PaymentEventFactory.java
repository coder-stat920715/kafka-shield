package com.kafkashield.producer.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.common.events.EventHeaders;
import com.kafkashield.common.events.PaymentEventV1;
import com.kafkashield.producer.config.ProducerProperties;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Component;

/** Builds the outbox row (payload, key, headers) for one payment. Serialization format is isolated here. */
@Component
public class PaymentEventFactory {

    private final ObjectMapper objectMapper;
    private final ProducerProperties properties;

    public PaymentEventFactory(ObjectMapper objectMapper, ProducerProperties properties) {
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    public OutboxMessage create(UUID eventId, UUID paymentId, String payer, String payee,
                                BigDecimal amount, String currency, Instant createdAt, String correlationId) {
        PaymentEventV1 event = new PaymentEventV1(eventId, paymentId, payer, payee, amount, currency,
                createdAt, PaymentEventV1.SCHEMA_VERSION);
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(EventHeaders.EVENT_ID, eventId.toString());
        headers.put(EventHeaders.PAYMENT_ID, paymentId.toString());
        headers.put(EventHeaders.CORRELATION_ID, correlationId);
        headers.put(EventHeaders.SCHEMA_VERSION, String.valueOf(PaymentEventV1.SCHEMA_VERSION));
        headers.put(EventHeaders.PRODUCED_AT, createdAt.toString());
        try {
            byte[] payload = objectMapper.writeValueAsString(event).getBytes(StandardCharsets.UTF_8);
            return new OutboxMessage(eventId, paymentId, properties.topic(),
                    properties.partitionKey().keyFor(paymentId, payer), payload,
                    objectMapper.writeValueAsString(headers));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize payment event " + eventId, e);
        }
    }
}
