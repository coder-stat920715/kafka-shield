package com.kafkashield.consumer.processing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.kafkashield.common.events.EventHeaders;
import com.kafkashield.common.events.ProcessingStatus;
import com.kafkashield.common.exceptions.PermanentProcessingException;
import com.kafkashield.consumer.config.ConsumerProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

@SuppressWarnings({"unchecked", "rawtypes"})
class FailureHandlerTest {

    private static final Instant NOW = Instant.parse("2026-11-28T10:00:00Z");

    private final KafkaTemplate<String, byte[]> kafka = mock(KafkaTemplate.class);
    private final FailureRecorder recorder = mock(FailureRecorder.class);
    private FailureHandler handler;
    private final UUID eventId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        ConsumerProperties props = new ConsumerProperties("record", "payment-events",
            List.of("retry-1s", "retry-5s", "retry-30s"), List.of(1000L, 5000L, 30000L), "payment-events-dlt", "audit",
            3, 1, 1000, 5000, new BigDecimal("1000"), 100, 200, true);
        handler = new FailureHandler(kafka, props, recorder, Clock.fixed(NOW, ZoneOffset.UTC), new SimpleMeterRegistry());
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.<SendResult<String, byte[]>>completedFuture(null));
    }

    private ConsumerRecord<String, byte[]> record(int attempt) {
        ConsumerRecord<String, byte[]> r = new ConsumerRecord<>("payment-events", 2, 41L, "ACC-1", "{}".getBytes(StandardCharsets.UTF_8));
        r.headers().add(new RecordHeader(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8)));
        if (attempt > 0) {
            r.headers().add(new RecordHeader(EventHeaders.RETRY_ATTEMPT, String.valueOf(attempt).getBytes(StandardCharsets.UTF_8)));
        }
        return r;
    }

    private ProcessingContext ctx(int attempt) {
        return new ProcessingContext("payment-events", 2, 41L, "g", "corr", null, attempt, 0, NOW, NOW);
    }

    private ProducerRecord<String, byte[]> sent() {
        ArgumentCaptor<ProducerRecord> c = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(c.capture());
        return c.getValue();
    }

    private static String h(ProducerRecord<String, byte[]> r, String name) {
        return r.headers().lastHeader(name) == null ? null
            : new String(r.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    @Test
    void firstTransientFailureGoesToRetry1sWithBackoffHeaders() {
        handler.route(record(0), ctx(0), new IllegalStateException("x"), FailureClass.TRANSIENT);
        ProducerRecord<String, byte[]> out = sent();
        assertThat(out.topic()).isEqualTo("retry-1s");
        assertThat(out.key()).isEqualTo("ACC-1");
        assertThat(h(out, EventHeaders.RETRY_ATTEMPT)).isEqualTo("1");
        assertThat(h(out, EventHeaders.RETRY_NOT_BEFORE)).isEqualTo(String.valueOf(NOW.toEpochMilli() + 1000));
        assertThat(h(out, EventHeaders.ORIGINAL_TOPIC)).isEqualTo("payment-events");
        assertThat(h(out, EventHeaders.ORIGINAL_OFFSET)).isEqualTo("41");
        verify(recorder).record(eq(eventId), any(), any(), eq(ProcessingStatus.RETRY_PENDING), eq(FailureClass.TRANSIENT),
            any(), eq("retry-1s"), any());
    }

    @Test
    void secondAndThirdFailuresUseLongerTiers() {
        handler.route(record(2), ctx(2), new IllegalStateException("x"), FailureClass.TRANSIENT);
        assertThat(sent().topic()).isEqualTo("retry-30s");
    }

    @Test
    void retryExhaustionGoesToDltWithExceptionDetails() {
        handler.route(record(3), ctx(3), new IllegalStateException("still failing"), FailureClass.TRANSIENT);
        ProducerRecord<String, byte[]> out = sent();
        assertThat(out.topic()).isEqualTo("payment-events-dlt");
        assertThat(h(out, EventHeaders.EXCEPTION_CLASS)).isEqualTo("java.lang.IllegalStateException");
        assertThat(h(out, EventHeaders.EXCEPTION_MESSAGE)).isEqualTo("still failing");
        assertThat(h(out, EventHeaders.RETRY_ATTEMPT)).isNull();
        verify(recorder).record(eq(eventId), any(), any(), eq(ProcessingStatus.DLT), any(), any(), eq(null), any());
    }

    @Test
    void permanentFailureSkipsRetriesAndMasksCardNumbers() {
        handler.route(record(0), ctx(0),
            new PermanentProcessingException("BAD", "card 4111 1111 1111 1111 rejected"), FailureClass.PERMANENT);
        ProducerRecord<String, byte[]> out = sent();
        assertThat(out.topic()).isEqualTo("payment-events-dlt");
        assertThat(h(out, EventHeaders.EXCEPTION_MESSAGE)).isEqualTo("card ****1111 rejected");
    }

    @Test
    void recordWithoutEventIdGetsASyntheticStableIdentity() {
        ConsumerRecord<String, byte[]> bare = new ConsumerRecord<>("payment-events", 1, 9L, null, "garbage".getBytes(StandardCharsets.UTF_8));
        handler.route(bare, ctx(0), new PermanentProcessingException("MALFORMED", "bad"), FailureClass.PERMANENT);
        ProducerRecord<String, byte[]> out = sent();
        assertThat(h(out, EventHeaders.EVENT_ID)).isEqualTo(FailureHandler.eventId(bare).toString());
        assertThat(h(out, EventHeaders.EVENT_ID_SYNTHETIC)).isEqualTo("true");
    }

    @Test
    void unconfirmedPublishThrowsSoTheSourceRecordIsNeverAcknowledged() {
        CompletableFuture<SendResult<String, byte[]>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(failed);

        assertThatThrownBy(() -> handler.route(record(0), ctx(0), new IllegalStateException("x"), FailureClass.TRANSIENT))
            .isInstanceOf(RoutingFailedException.class);
        verify(recorder, never()).record(any(), any(), any(), any(), any(), any(), any(), any());
    }
}
