package com.kafkashield.producer.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.producer.config.PartitionKeyStrategy;
import com.kafkashield.producer.config.ProducerProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@SuppressWarnings({"unchecked", "rawtypes"})
class OutboxRelayTest {

    private final OutboxRepository repository = mock(OutboxRepository.class);
    private final KafkaTemplate<String, byte[]> kafka = mock(KafkaTemplate.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private OutboxRelay relay;

    @BeforeEach
    void setUp() {
        ProducerProperties props = new ProducerProperties("payment-events", PartitionKeyStrategy.ACCOUNT,
            10, 100, 1000, true, 1000, 1000000, 24);
        relay = new OutboxRelay(repository, kafka, new TransactionTemplate(mock(PlatformTransactionManager.class)),
            props, new ObjectMapper(), registry);
    }

    private static PendingOutboxRow row(UUID eventId) {
        return new PendingOutboxRow(eventId, UUID.randomUUID(), "payment-events", "ACC-1",
            "{}".getBytes(StandardCharsets.UTF_8), "{\"x-event-id\":\"" + eventId + "\"}");
    }

    private static CompletableFuture<SendResult<String, byte[]>> ok() {
        return CompletableFuture.completedFuture(null);
    }

    @Test
    void emptyOutboxPublishesNothing() {
        when(repository.lockPending(anyInt())).thenReturn(List.of());
        assertThat(relay.publishPending()).isZero();
        verify(kafka, never()).send(any(ProducerRecord.class));
    }

    @Test
    void successfulSendsAreMarkedPublishedAndCarryKeyAndHeaders() {
        UUID id = UUID.randomUUID();
        PendingOutboxRow r = row(id);
        when(repository.lockPending(anyInt())).thenReturn(List.of(r));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(ok());

        assertThat(relay.publishPending()).isEqualTo(1);

        ArgumentCaptor<ProducerRecord> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(captor.capture());
        assertThat(captor.getValue().key()).isEqualTo("ACC-1");
        assertThat(new String(captor.getValue().headers().lastHeader("x-event-id").value(), StandardCharsets.UTF_8))
            .isEqualTo(id.toString());
        verify(repository).markPublished(List.of(r));
        assertThat(registry.counter("kafkashield.outbox.published").count()).isEqualTo(1.0);
    }

    @Test
    void failedSendStaysPendingAndRecordsError() {
        PendingOutboxRow good = row(UUID.randomUUID());
        PendingOutboxRow bad = row(UUID.randomUUID());
        when(repository.lockPending(anyInt())).thenReturn(List.of(good, bad));
        CompletableFuture<SendResult<String, byte[]>> failure = new CompletableFuture<>();
        failure.completeExceptionally(new RuntimeException("broker down"));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(ok()).thenReturn(failure);

        assertThat(relay.publishPending()).isEqualTo(1);

        verify(repository).markPublished(List.of(good));
        verify(repository, times(1)).markAttemptFailed(eq(bad.eventId()), anyString());
        verify(repository, never()).markAttemptFailed(eq(good.eventId()), anyString());
        assertThat(registry.counter("kafkashield.outbox.publish.failures").count()).isEqualTo(1.0);
    }
}
