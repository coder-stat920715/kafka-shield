package com.kafkashield.producer.outbox;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.producer.config.ProducerProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishes PENDING outbox rows to Kafka. Delivery is at-least-once: a crash after Kafka acknowledged a record
 * but before the row is marked PUBLISHED re-sends it, and consumers de-duplicate by eventId (ADR-001).
 */
@Component
@ConditionalOnProperty(name = "kafkashield.producer.outbox-relay-enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private static final TypeReference<Map<String, String>> HEADER_MAP = new TypeReference<>() { };

    private final OutboxRepository repository;
    private final KafkaTemplate<String, byte[]> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final ProducerProperties properties;
    private final ObjectMapper objectMapper;
    private final Counter published;
    private final Counter failed;

    public OutboxRelay(OutboxRepository repository, KafkaTemplate<String, byte[]> kafkaTemplate,
                       TransactionTemplate transactionTemplate, ProducerProperties properties,
                       ObjectMapper objectMapper, MeterRegistry registry) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.transactionTemplate = transactionTemplate;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.published = Counter.builder("kafkashield.outbox.published").register(registry);
        this.failed = Counter.builder("kafkashield.outbox.publish.failures").register(registry);
    }

    @Scheduled(fixedDelayString = "${kafkashield.producer.outbox-poll-interval-ms}")
    public void poll() {
        try {
            int sent;
            do {
                sent = publishPending();
            } while (sent == properties.outboxBatchSize());
        } catch (RuntimeException e) {
            // Database or Kafka unavailable: rows remain PENDING, the next poll retries.
            log.warn("Outbox poll failed: {}", e.toString());
        }
    }

    /** Publishes one batch. Returns the number of rows successfully published. */
    public int publishPending() {
        Integer result = transactionTemplate.execute(status -> {
            List<PendingOutboxRow> rows = repository.lockPending(properties.outboxBatchSize());
            if (rows.isEmpty()) {
                return 0;
            }
            List<CompletableFuture<SendResult<String, byte[]>>> futures = new ArrayList<>(rows.size());
            for (PendingOutboxRow row : rows) {
                futures.add(kafkaTemplate.send(toRecord(row)));
            }
            List<PendingOutboxRow> ok = new ArrayList<>();
            for (int i = 0; i < rows.size(); i++) {
                PendingOutboxRow row = rows.get(i);
                try {
                    futures.get(i).get(properties.outboxSendTimeoutMs(), TimeUnit.MILLISECONDS);
                    ok.add(row);
                } catch (Exception e) {
                    if (e instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    failed.increment();
                    repository.markAttemptFailed(row.eventId(), e.toString());
                    log.warn("Publish failed eventId={} : {}", row.eventId(), e.toString());
                }
            }
            repository.markPublished(ok);
            published.increment(ok.size());
            return ok.size();
        });
        return result == null ? 0 : result;
    }

    private ProducerRecord<String, byte[]> toRecord(PendingOutboxRow row) {
        ProducerRecord<String, byte[]> record =
                new ProducerRecord<>(row.topic(), null, row.partitionKey(), row.payload());
        try {
            Map<String, String> headers = objectMapper.readValue(row.headersJson(), HEADER_MAP);
            headers.forEach((k, v) -> record.headers().add(new RecordHeader(k, v.getBytes(StandardCharsets.UTF_8))));
        } catch (java.io.IOException e) {
            throw new IllegalStateException("Corrupt headers for outbox row " + row.eventId(), e);
        }
        return record;
    }
}
