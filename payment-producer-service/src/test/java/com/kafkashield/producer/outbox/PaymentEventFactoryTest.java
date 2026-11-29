package com.kafkashield.producer.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.kafkashield.common.events.EventHeaders;
import com.kafkashield.producer.config.PartitionKeyStrategy;
import com.kafkashield.producer.config.ProducerProperties;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PaymentEventFactoryTest {

    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());

    private PaymentEventFactory factory(PartitionKeyStrategy strategy) {
        return new PaymentEventFactory(mapper,
            new ProducerProperties("payment-events", strategy, 100, 200, 5000, true, 1000, 1000000, 24));
    }

    @Test
    void accountStrategyUsesPayerAsKeyAndCarriesHeaders() throws Exception {
        UUID eventId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();
        OutboxMessage m = factory(PartitionKeyStrategy.ACCOUNT).create(eventId, paymentId, "ACC-1", "ACC-2",
            new BigDecimal("12.50"), "USD", Instant.parse("2026-11-28T10:00:00Z"), "corr-1");

        assertThat(m.partitionKey()).isEqualTo("ACC-1");
        assertThat(m.topic()).isEqualTo("payment-events");
        JsonNode headers = mapper.readTree(m.headersJson());
        assertThat(headers.get(EventHeaders.EVENT_ID).asText()).isEqualTo(eventId.toString());
        assertThat(headers.get(EventHeaders.CORRELATION_ID).asText()).isEqualTo("corr-1");
        assertThat(headers.get(EventHeaders.SCHEMA_VERSION).asText()).isEqualTo("1");

        JsonNode payload = mapper.readTree(new String(m.payload(), StandardCharsets.UTF_8));
        assertThat(payload.get("eventId").asText()).isEqualTo(eventId.toString());
        assertThat(payload.get("paymentId").asText()).isEqualTo(paymentId.toString());
        assertThat(payload.get("schemaVersion").asInt()).isEqualTo(1);
    }

    @Test
    void paymentStrategyUsesPaymentIdAsKey() {
        UUID paymentId = UUID.randomUUID();
        OutboxMessage m = factory(PartitionKeyStrategy.PAYMENT).create(UUID.randomUUID(), paymentId, "ACC-1", "ACC-2",
            BigDecimal.ONE, "USD", Instant.now(), "corr-1");
        assertThat(m.partitionKey()).isEqualTo(paymentId.toString());
    }
}
