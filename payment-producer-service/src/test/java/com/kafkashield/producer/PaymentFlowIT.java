package com.kafkashield.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * REST -> outbox -> Kafka with real PostgreSQL and Kafka. Requires Docker; skipped (not passed) without it.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers(disabledWithoutDocker = true)
class PaymentFlowIT {

    @Container
    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:17");
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    private static final String BODY = "{\"payerAccountId\":\"ACC-1\",\"payeeAccountId\":\"ACC-2\","
        + "\"amount\":25.00,\"currency\":\"USD\"}";

    private static KafkaConsumer<String, byte[]> consumer;
    private static final List<ConsumerRecord<String, byte[]>> SEEN = new ArrayList<>();

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", PG::getJdbcUrl);
        r.add("spring.datasource.username", PG::getUsername);
        r.add("spring.datasource.password", PG::getPassword);
        r.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        r.add("kafkashield.topics.auto-create", () -> "true");
        r.add("kafkashield.producer.outbox-poll-interval-ms", () -> "100");
    }

    @Autowired
    TestRestTemplate rest;
    @Autowired
    JdbcTemplate jdbc;

    @BeforeAll
    static void startConsumer() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        consumer = new KafkaConsumer<>(p);
    }

    @AfterAll
    static void stopConsumer() {
        if (consumer != null) {
            consumer.close();
        }
    }

    private HttpEntity<String> request(String key, String body) {
        HttpHeaders h = new HttpHeaders();
        h.setContentType(MediaType.APPLICATION_JSON);
        h.add("X-Client-Id", "it-client");
        h.add("Idempotency-Key", key);
        return new HttpEntity<>(body, h);
    }

    private static String header(ConsumerRecord<String, byte[]> rec, String name) {
        Header h = rec.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    private void awaitEvent(String eventId) {
        if (consumer.subscription().isEmpty()) {
            consumer.subscribe(List.of("payment-events"));
        }
        await().atMost(Duration.ofSeconds(45)).until(() -> {
            consumer.poll(Duration.ofMillis(500)).forEach(SEEN::add);
            return SEEN.stream().anyMatch(rec -> eventId.equals(header(rec, "x-event-id")));
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void acceptedPaymentIsPublishedAndOutboxMarkedPublished() {
        ResponseEntity<Map> created = rest.postForEntity("/api/v1/payments", request("flow-1", BODY), Map.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        String paymentId = (String) created.getBody().get("paymentId");

        String eventId = jdbc.queryForObject("SELECT event_id::text FROM outbox_event WHERE aggregate_id = ?::uuid",
            String.class, paymentId);
        awaitEvent(eventId);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
            assertThat(jdbc.queryForObject("SELECT status FROM outbox_event WHERE event_id = ?::uuid", String.class, eventId))
                .isEqualTo("PUBLISHED"));
        assertThat(jdbc.queryForObject("SELECT status FROM payment WHERE payment_id = ?::uuid", String.class, paymentId))
            .isEqualTo("PUBLISHED");
        ConsumerRecord<String, byte[]> rec = SEEN.stream()
            .filter(x -> eventId.equals(header(x, "x-event-id"))).findFirst().orElseThrow();
        assertThat(rec.key()).isEqualTo("ACC-1");
        assertThat(header(rec, "x-correlation-id")).isNotBlank();
    }

    @Test
    @SuppressWarnings("unchecked")
    void sameIdempotencyKeyCreatesOnePaymentAndOneOutboxRow() {
        ResponseEntity<Map> first = rest.postForEntity("/api/v1/payments", request("flow-2", BODY), Map.class);
        ResponseEntity<Map> second = rest.postForEntity("/api/v1/payments", request("flow-2", BODY), Map.class);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(second.getBody().get("paymentId")).isEqualTo(first.getBody().get("paymentId"));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_event WHERE aggregate_id = ?::uuid",
            Long.class, first.getBody().get("paymentId"))).isEqualTo(1L);
    }

    @Test
    @SuppressWarnings("unchecked")
    void reusingKeyWithDifferentBodyIsRejected() {
        rest.postForEntity("/api/v1/payments", request("flow-3", BODY), Map.class);
        ResponseEntity<Map> other = rest.postForEntity("/api/v1/payments",
            request("flow-3", BODY.replace("25.00", "99.00")), Map.class);
        assertThat(other.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }

    @Test
    @SuppressWarnings("unchecked")
    void invalidPaymentIsRejectedAndNothingIsStored() {
        long before = jdbc.queryForObject("SELECT count(*) FROM outbox_event", Long.class);
        ResponseEntity<Map> bad = rest.postForEntity("/api/v1/payments",
            request("flow-4", BODY.replace("25.00", "-1")), Map.class);
        assertThat(bad.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_event", Long.class)).isEqualTo(before);
    }

    /** Scenario 12 in miniature: a row committed to the outbox but never sent is published by the relay. */
    @Test
    void pendingRowLeftByACrashedProducerIsRecoveredByTheRelay() {
        UUID eventId = UUID.randomUUID();
        jdbc.update("INSERT INTO outbox_event(event_id, aggregate_id, topic, partition_key, payload, headers) "
                + "VALUES (?, ?, 'payment-events', 'ACC-9', ?, ?::jsonb)",
            eventId, UUID.randomUUID(), "{\"recovered\":true}".getBytes(StandardCharsets.UTF_8),
            "{\"x-event-id\":\"" + eventId + "\"}");

        awaitEvent(eventId.toString());

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
            assertThat(jdbc.queryForObject("SELECT status FROM outbox_event WHERE event_id = ?", String.class, eventId))
                .isEqualTo("PUBLISHED"));
    }
}
