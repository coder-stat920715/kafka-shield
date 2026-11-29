package com.kafkashield.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.common.events.EventHeaders;
import com.kafkashield.common.events.PaymentEventV1;
import com.kafkashield.common.exceptions.TransientProcessingException;
import com.kafkashield.consumer.processing.LedgerRepository;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Kafka -> consumer -> PostgreSQL with real containers. Covers success, duplicate delivery, poison messages,
 * permanent business failure and retry exhaustion. Requires Docker; skipped (not passed) without it.
 */
@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
class ConsumerFlowIT {

    @Container
    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:17");
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    private static KafkaProducer<String, byte[]> producer;
    private static KafkaConsumer<String, byte[]> dltConsumer;
    private static final List<ConsumerRecord<String, byte[]>> DLT_SEEN = new ArrayList<>();

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", PG::getJdbcUrl);
        r.add("spring.datasource.username", PG::getUsername);
        r.add("spring.datasource.password", PG::getPassword);
        r.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        r.add("spring.security.oauth2.resourceserver.jwt.public-key-location", () -> "classpath:test-public.pem");
        r.add("kafkashield.consumer.initial-balance", () -> "1000");
        r.add("kafkashield.consumer.retry-delays-ms", () -> "200,300,400");
        r.add("management.otlp.tracing.endpoint", () -> "http://localhost:1/v1/traces");
    }

    @Autowired
    JdbcTemplate jdbc;
    @Autowired
    ObjectMapper mapper;
    @MockitoSpyBean
    LedgerRepository ledger;

    @BeforeAll
    static void kafkaSetup() throws Exception {
        try (AdminClient admin = AdminClient.create(java.util.Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of("payment-events", "payment-events-retry-1s", "payment-events-retry-5s",
                "payment-events-retry-30s", "payment-events-dlt", "payment-audit-events").stream()
                .map(n -> new NewTopic(n, 1, (short) 1)).toList()).all().get();
        }
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producer = new KafkaProducer<>(p);

        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        c.put(ConsumerConfig.GROUP_ID_CONFIG, "it-dlt-" + UUID.randomUUID());
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        dltConsumer = new KafkaConsumer<>(c);
        dltConsumer.subscribe(List.of("payment-events-dlt"));
    }

    @AfterAll
    static void close() {
        if (producer != null) {
            producer.close();
        }
        if (dltConsumer != null) {
            dltConsumer.close();
        }
    }

    private PaymentEventV1 event(String payer, String payee, String amount) {
        return new PaymentEventV1(UUID.randomUUID(), UUID.randomUUID(), payer, payee, new BigDecimal(amount),
            "USD", Instant.now(), 1);
    }

    private void send(PaymentEventV1 e) throws Exception {
        ProducerRecord<String, byte[]> r = new ProducerRecord<>("payment-events", e.payerAccountId(), mapper.writeValueAsBytes(e));
        r.headers().add(new RecordHeader(EventHeaders.EVENT_ID, e.eventId().toString().getBytes(StandardCharsets.UTF_8)));
        r.headers().add(new RecordHeader(EventHeaders.PAYMENT_ID, e.paymentId().toString().getBytes(StandardCharsets.UTF_8)));
        producer.send(r).get();
    }

    private ConsumerRecord<String, byte[]> awaitDlt(String eventId) {
        await().atMost(Duration.ofSeconds(60)).until(() -> {
            dltConsumer.poll(Duration.ofMillis(500)).forEach(DLT_SEEN::add);
            return DLT_SEEN.stream().anyMatch(r -> eventId.equals(header(r, EventHeaders.EVENT_ID)));
        });
        return DLT_SEEN.stream().filter(r -> eventId.equals(header(r, EventHeaders.EVENT_ID))).findFirst().orElseThrow();
    }

    private static String header(ConsumerRecord<String, byte[]> r, String name) {
        return r.headers().lastHeader(name) == null ? null
            : new String(r.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private BigDecimal balance(String account) {
        return jdbc.queryForObject("SELECT balance FROM account WHERE account_id = ?", BigDecimal.class, account);
    }

    private String inboxStatus(UUID id) {
        List<String> s = jdbc.queryForList("SELECT status FROM inbox_event WHERE event_id = ?", String.class, id);
        return s.isEmpty() ? null : s.get(0);
    }

    @Test
    void successfulPaymentMovesMoneyExactlyOnce() throws Exception {
        PaymentEventV1 e = event("A-100", "B-100", "10.00");
        send(e);
        await().atMost(Duration.ofSeconds(30)).until(() -> "SUCCESS".equals(inboxStatus(e.eventId())));
        assertThat(balance("A-100")).isEqualByComparingTo("990.00");
        assertThat(balance("B-100")).isEqualByComparingTo("1010.00");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM payment_ledger WHERE event_id = ?", Long.class, e.eventId()))
            .isEqualTo(2L);
    }

    @Test
    void duplicateDeliveryDoesNotDebitTwice() throws Exception {
        PaymentEventV1 e = event("A-200", "B-200", "10.00");
        send(e);
        send(e);
        send(e);
        await().atMost(Duration.ofSeconds(30)).until(() -> "SUCCESS".equals(inboxStatus(e.eventId())));
        // Marker event on the same partition: once it is done, the three duplicates before it were all handled.
        PaymentEventV1 marker = event("A-201", "B-201", "1.00");
        send(marker);
        await().atMost(Duration.ofSeconds(30)).until(() -> "SUCCESS".equals(inboxStatus(marker.eventId())));

        assertThat(balance("A-200")).isEqualByComparingTo("990.00");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM payment_ledger WHERE event_id = ?", Long.class, e.eventId()))
            .isEqualTo(2L);
    }

    @Test
    void poisonMessageGoesToDltAsPermanentWithTraceableIdentity() throws Exception {
        UUID id = UUID.randomUUID();
        ProducerRecord<String, byte[]> r = new ProducerRecord<>("payment-events", "ACC-X", "{this is not json".getBytes(StandardCharsets.UTF_8));
        r.headers().add(new RecordHeader(EventHeaders.EVENT_ID, id.toString().getBytes(StandardCharsets.UTF_8)));
        producer.send(r).get();

        ConsumerRecord<String, byte[]> dlt = awaitDlt(id.toString());
        assertThat(header(dlt, EventHeaders.FAILURE_TYPE)).isEqualTo("PERMANENT");
        assertThat(header(dlt, EventHeaders.EXCEPTION_CLASS)).contains("PermanentProcessingException");
        assertThat(header(dlt, EventHeaders.ORIGINAL_TOPIC)).isEqualTo("payment-events");
        await().atMost(Duration.ofSeconds(15)).until(() -> "DLT".equals(inboxStatus(id)));
    }

    @Test
    void insufficientFundsIsPermanentAndLeavesBalancesUntouched() throws Exception {
        PaymentEventV1 e = event("A-300", "B-300", "5000.00");
        send(e);
        ConsumerRecord<String, byte[]> dlt = awaitDlt(e.eventId().toString());
        assertThat(header(dlt, EventHeaders.FAILURE_TYPE)).isEqualTo("PERMANENT");
        assertThat(balance("A-300")).isEqualByComparingTo("1000.00");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM payment_ledger WHERE event_id = ?", Long.class, e.eventId()))
            .isZero();
    }

    @Test
    void repeatedTransientFailuresWalkThroughAllRetryTiersThenReachTheDlt() throws Exception {
        PaymentEventV1 e = event("A-400", "B-400", "10.00");
        doThrow(new TransientProcessingException("simulated outage", null))
            .when(ledger).apply(argThat(ev -> ev != null && ev.eventId().equals(e.eventId())), any());
        send(e);

        ConsumerRecord<String, byte[]> dlt = awaitDlt(e.eventId().toString());
        assertThat(header(dlt, EventHeaders.FAILURE_TYPE)).isEqualTo("TRANSIENT");
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(jdbc.queryForObject("SELECT count(*) FROM audit_outbox WHERE event_id = ? AND event_type = 'RETRY_PENDING'",
                Long.class, e.eventId())).isEqualTo(3L);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM audit_outbox WHERE event_id = ? AND event_type = 'DLT'",
                Long.class, e.eventId())).isEqualTo(1L);
        });
        assertThat(balance("A-400")).isEqualByComparingTo("1000.00");
    }
}
