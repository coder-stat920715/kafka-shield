package com.kafkashield.consumer.processing;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.common.events.EventHeaders;
import com.kafkashield.common.events.PaymentEventV1;
import com.kafkashield.common.exceptions.PermanentProcessingException;
import com.kafkashield.consumer.config.ConsumerProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Per-record pipeline: parse, validate, process transactionally, and on failure route to retry/DLT.
 * It never acknowledges; it returns an Outcome and the listener acknowledges or nacks.
 */
@Component
public class PaymentEventProcessor {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventProcessor.class);

    private final ObjectMapper mapper;
    private final PaymentProcessingService service;
    private final ExceptionClassifier classifier;
    private final FailureHandler failureHandler;
    private final ConsumerProperties props;
    private final Clock clock;
    private final String consumerGroup;
    private final Counter consumed;
    private final Counter processed;
    private final Counter duplicates;
    private final Counter infraUnavailable;
    private final Timer processingLatency;
    private final Timer e2eLatency;

    public PaymentEventProcessor(ObjectMapper mapper, PaymentProcessingService service, ExceptionClassifier classifier,
                                 FailureHandler failureHandler, ConsumerProperties props, Clock clock,
                                 MeterRegistry registry, @Value("${spring.kafka.consumer.group-id}") String consumerGroup) {
        this.mapper = mapper;
        this.service = service;
        this.classifier = classifier;
        this.failureHandler = failureHandler;
        this.props = props;
        this.clock = clock;
        this.consumerGroup = consumerGroup;
        this.consumed = Counter.builder("kafkashield.consumer.consumed").register(registry);
        this.processed = Counter.builder("kafkashield.consumer.processed").register(registry);
        this.duplicates = Counter.builder("kafkashield.consumer.duplicates").register(registry);
        this.infraUnavailable = Counter.builder("kafkashield.consumer.infra.unavailable").register(registry);
        this.processingLatency = Timer.builder("kafkashield.consumer.processing.latency").register(registry);
        this.e2eLatency = Timer.builder("kafkashield.consumer.e2e.latency").register(registry);
    }

    /** For retry topics: how long until this record is due, or Duration.ZERO when it can run now. */
    public Duration waitUntilDue(ConsumerRecord<String, byte[]> record) {
        String notBefore = header(record, EventHeaders.RETRY_NOT_BEFORE);
        if (notBefore == null) {
            return Duration.ZERO;
        }
        try {
            long remaining = Long.parseLong(notBefore) - clock.millis();
            return remaining > 0 ? Duration.ofMillis(remaining) : Duration.ZERO;
        } catch (NumberFormatException e) {
            return Duration.ZERO;
        }
    }

    public Outcome process(ConsumerRecord<String, byte[]> record) {
        consumed.increment();
        ProcessingContext ctx = context(record);
        Instant started = clock.instant();
        try {
            PaymentEventV1 event = parse(record.value());
            validate(event);
            PaymentProcessingService.Result result = service.process(event, ctx);
            if (result == PaymentProcessingService.Result.DUPLICATE) {
                duplicates.increment();
                log.info("Duplicate event {} ignored", event.eventId());
            } else {
                processed.increment();
                e2eLatency.record(Duration.between(event.createdAt(), clock.instant()));
            }
            processingLatency.record(Duration.between(started, clock.instant()));
            return Outcome.DONE;
        } catch (Exception ex) {
            return handleFailure(record, ctx, ex);
        }
    }

    private Outcome handleFailure(ConsumerRecord<String, byte[]> record, ProcessingContext ctx, Exception ex) {
        FailureClass fc = classifier.classify(ex);
        if (fc == FailureClass.INFRASTRUCTURE) {
            infraUnavailable.increment();
            log.warn("Infrastructure unavailable, backing off {} ms: {}", props.infraBackoffMs(), ex.toString());
            return Outcome.backoff(Duration.ofMillis(props.infraBackoffMs()));
        }
        try {
            failureHandler.route(record, ctx, ex, fc);
            return Outcome.DONE;
        } catch (RoutingFailedException routing) {
            log.error("Routing failed; record stays unacknowledged: {}", routing.getMessage(), routing);
            return Outcome.backoff(Duration.ofMillis(props.infraBackoffMs()));
        }
    }

    private PaymentEventV1 parse(byte[] value) {
        if (value == null) {
            throw new PermanentProcessingException("EMPTY_PAYLOAD", "Record has no value");
        }
        try {
            return mapper.readValue(value, PaymentEventV1.class);
        } catch (IOException e) {
            // Deliberately do not include the payload in the message.
            throw new PermanentProcessingException("MALFORMED_PAYLOAD", "Payload is not a valid PaymentEventV1", e);
        }
    }

    static void validate(PaymentEventV1 e) {
        if (e.eventId() == null || e.paymentId() == null) {
            throw new PermanentProcessingException("MISSING_IDENTITY", "eventId and paymentId are required");
        }
        if (e.schemaVersion() != PaymentEventV1.SCHEMA_VERSION) {
            throw new PermanentProcessingException("UNSUPPORTED_SCHEMA", "Unsupported schemaVersion " + e.schemaVersion());
        }
        if (e.payerAccountId() == null || e.payerAccountId().isBlank() || e.payeeAccountId() == null
                || e.payeeAccountId().isBlank() || e.payerAccountId().equals(e.payeeAccountId())) {
            throw new PermanentProcessingException("INVALID_ACCOUNTS", "payer and payee must be present and different");
        }
        if (e.amount() == null || e.amount().signum() <= 0) {
            throw new PermanentProcessingException("INVALID_AMOUNT", "amount must be positive");
        }
        if (e.currency() == null || !e.currency().matches("[A-Z]{3}") || e.createdAt() == null) {
            throw new PermanentProcessingException("INVALID_FIELDS", "currency or createdAt invalid");
        }
    }

    private ProcessingContext context(ConsumerRecord<String, byte[]> r) {
        return new ProcessingContext(r.topic(), r.partition(), r.offset(), consumerGroup,
                header(r, EventHeaders.CORRELATION_ID), header(r, "traceparent"),
                intHeader(r, EventHeaders.RETRY_ATTEMPT), intHeader(r, EventHeaders.REPLAY_COUNT),
                Instant.ofEpochMilli(r.timestamp()), clock.instant());
    }

    private static String header(ConsumerRecord<String, byte[]> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static int intHeader(ConsumerRecord<String, byte[]> r, String name) {
        String v = header(r, name);
        try {
            return v == null ? 0 : Integer.parseInt(v);
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
