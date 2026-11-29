package com.kafkashield.consumer.processing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.kafkashield.common.events.EventHeaders;
import com.kafkashield.common.events.PaymentEventV1;
import com.kafkashield.common.exceptions.TransientProcessingException;
import com.kafkashield.consumer.config.ConsumerProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.CannotCreateTransactionException;

class PaymentEventProcessorTest {

    private static final Instant NOW = Instant.parse("2026-11-28T10:00:00Z");

    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final PaymentProcessingService service = mock(PaymentProcessingService.class);
    private final FailureHandler failureHandler = mock(FailureHandler.class);
    private PaymentEventProcessor processor;

    @BeforeEach
    void setUp() {
        ConsumerProperties props = new ConsumerProperties("record", "payment-events",
            List.of("r1", "r2", "r3"), List.of(1000L, 5000L, 30000L), "dlt", "audit",
            3, 1, 1000, 5000, new BigDecimal("1000"), 100, 200, true);
        processor = new PaymentEventProcessor(mapper, service, new ExceptionClassifier(), failureHandler, props,
            Clock.fixed(NOW, ZoneOffset.UTC), new SimpleMeterRegistry(), "test-group");
    }

    private PaymentEventV1 event() {
        return new PaymentEventV1(UUID.randomUUID(), UUID.randomUUID(), "ACC-1", "ACC-2", new BigDecimal("10.00"),
            "USD", NOW, 1);
    }

    private ConsumerRecord<String, byte[]> record(byte[] value) {
        return new ConsumerRecord<>("payment-events", 0, 7L, "ACC-1", value);
    }

    private byte[] json(PaymentEventV1 e) throws Exception {
        return mapper.writeValueAsBytes(e);
    }

    @Test
    void validEventIsProcessedAndDone() throws Exception {
        when(service.process(any(), any())).thenReturn(PaymentProcessingService.Result.PROCESSED);
        Outcome o = processor.process(record(json(event())));
        assertThat(o.done()).isTrue();
        verify(failureHandler, never()).route(any(), any(), any(), any());
    }

    @Test
    void duplicateIsDoneWithoutFailureRouting() throws Exception {
        when(service.process(any(), any())).thenReturn(PaymentProcessingService.Result.DUPLICATE);
        assertThat(processor.process(record(json(event()))).done()).isTrue();
        verify(failureHandler, never()).route(any(), any(), any(), any());
    }

    @Test
    void malformedJsonIsRoutedAsPermanent() {
        Outcome o = processor.process(record("{not json".getBytes(StandardCharsets.UTF_8)));
        assertThat(o.done()).isTrue();
        verify(failureHandler).route(any(), any(), any(), eq(FailureClass.PERMANENT));
        verify(service, never()).process(any(), any());
    }

    @Test
    void invalidAmountIsRoutedAsPermanent() throws Exception {
        PaymentEventV1 e = event();
        PaymentEventV1 bad = new PaymentEventV1(e.eventId(), e.paymentId(), "ACC-1", "ACC-2", new BigDecimal("-1"),
            "USD", NOW, 1);
        processor.process(record(json(bad)));
        verify(failureHandler).route(any(), any(), any(), eq(FailureClass.PERMANENT));
    }

    @Test
    void transientFailureIsRoutedAsTransient() throws Exception {
        doThrow(new TransientProcessingException("boom", null)).when(service).process(any(), any());
        assertThat(processor.process(record(json(event()))).done()).isTrue();
        verify(failureHandler).route(any(), any(), any(), eq(FailureClass.TRANSIENT));
    }

    @Test
    void databaseOutageBacksOffWithoutRoutingAndWithoutAck() throws Exception {
        doThrow(new CannotCreateTransactionException("db down")).when(service).process(any(), any());
        Outcome o = processor.process(record(json(event())));
        assertThat(o.done()).isFalse();
        assertThat(o.delay()).isEqualTo(Duration.ofMillis(5000));
        verify(failureHandler, never()).route(any(), any(), any(), any());
    }

    @Test
    void failedRoutingLeavesRecordUnacknowledged() {
        doThrow(new RoutingFailedException("dlt down", null)).when(failureHandler).route(any(), any(), any(), any());
        Outcome o = processor.process(record("{bad".getBytes(StandardCharsets.UTF_8)));
        assertThat(o.done()).isFalse();
    }

    @Test
    void retryRecordNotYetDueWaitsForTheRemainingTime() {
        ConsumerRecord<String, byte[]> r = record(new byte[0]);
        r.headers().add(new RecordHeader(EventHeaders.RETRY_NOT_BEFORE,
            String.valueOf(NOW.toEpochMilli() + 750).getBytes(StandardCharsets.UTF_8)));
        assertThat(processor.waitUntilDue(r)).isEqualTo(Duration.ofMillis(750));
    }

    @Test
    void retryRecordAlreadyDueDoesNotWait() {
        ConsumerRecord<String, byte[]> r = record(new byte[0]);
        r.headers().add(new RecordHeader(EventHeaders.RETRY_NOT_BEFORE,
            String.valueOf(NOW.toEpochMilli() - 1).getBytes(StandardCharsets.UTF_8)));
        assertThat(processor.waitUntilDue(r)).isZero();
    }
}
