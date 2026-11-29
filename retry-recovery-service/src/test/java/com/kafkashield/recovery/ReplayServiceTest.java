package com.kafkashield.recovery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.kafkashield.common.events.EventHeaders;
import com.kafkashield.recovery.config.RecoveryProperties;
import com.kafkashield.recovery.dlt.DltRecord;
import com.kafkashield.recovery.dlt.DltRepository;
import com.kafkashield.recovery.replay.BulkReplayResult;
import com.kafkashield.recovery.replay.ReplayExceptions;
import com.kafkashield.recovery.replay.ReplayRepository;
import com.kafkashield.recovery.replay.ReplayResult;
import com.kafkashield.recovery.replay.ReplayService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
class ReplayServiceTest {

    private static final Instant NOW = Instant.parse("2026-11-28T10:00:00Z");

    private final DltRepository dlt = mock(DltRepository.class);
    private final ReplayRepository replays = mock(ReplayRepository.class);
    private final KafkaTemplate<String, byte[]> kafka = mock(KafkaTemplate.class);
    private ReplayService service;
    private final UUID eventId = UUID.randomUUID();
    private final UUID dltId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        RecoveryProperties props = new RecoveryProperties("payment-events-dlt", "payment-events", "payment-audit-events",
            1000, 5000, 2, 5, 100);
        service = new ReplayService(dlt, replays, kafka, new TransactionTemplate(mock(PlatformTransactionManager.class)),
            props, new ObjectMapper().registerModule(new JavaTimeModule()), Clock.fixed(NOW, ZoneOffset.UTC),
            new SimpleMeterRegistry());
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.<SendResult<String, byte[]>>completedFuture(null));
        when(dlt.transition(any(), anyString(), anyString(), org.mockito.ArgumentMatchers.anyBoolean())).thenReturn(true);
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(EventHeaders.EVENT_ID, eventId.toString());
        headers.put(EventHeaders.FAILURE_TYPE, "TRANSIENT");
        headers.put(EventHeaders.EXCEPTION_CLASS, "java.lang.IllegalStateException");
        headers.put("x-record-key", "ACC-1");
        when(dlt.loadPayload(dltId)).thenReturn(new DltRepository.ReplayPayload("{}".getBytes(StandardCharsets.UTF_8), headers));
    }

    private DltRecord record(String status, int replayCount, Instant lastUpdated) {
        return new DltRecord(dltId, eventId, UUID.randomUUID(), status, "payment-events", 1, 10L, "payment-events-dlt",
            0, 3L, "TRANSIENT", "java.lang.IllegalStateException", "boom", replayCount, NOW, lastUpdated);
    }

    @Test
    void replayRepublishesWithOriginalKeyEventIdAndReplayHeader() {
        when(dlt.findReplayableByEvent(eq(eventId), anyInt())).thenReturn(Optional.of(record("DLT", 0, NOW)));

        ReplayResult r = service.replayEvent(eventId, "alice", "OPERATOR", "fixed downstream", "10.0.0.1");

        assertThat(r.replayAttempt()).isEqualTo(1);
        assertThat(r.eventId()).isEqualTo(eventId);
        ArgumentCaptor<ProducerRecord> c = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(c.capture());
        ProducerRecord<String, byte[]> sent = c.getValue();
        assertThat(sent.topic()).isEqualTo("payment-events");
        assertThat(sent.key()).isEqualTo("ACC-1");
        assertThat(new String(sent.headers().lastHeader(EventHeaders.EVENT_ID).value(), StandardCharsets.UTF_8))
            .isEqualTo(eventId.toString());
        assertThat(new String(sent.headers().lastHeader(EventHeaders.REPLAY_COUNT).value(), StandardCharsets.UTF_8))
            .isEqualTo("1");
        assertThat(sent.headers().lastHeader(EventHeaders.FAILURE_TYPE)).isNull();
        assertThat(sent.headers().lastHeader(EventHeaders.EXCEPTION_CLASS)).isNull();
        verify(dlt).transition(dltId, "REPLAY_PENDING", "REPLAYED", true);
        verify(replays).adminAudit("alice", "OPERATOR", "REPLAY_EVENT", eventId.toString(), "SUCCESS", "10.0.0.1");
    }

    @Test
    void replayLimitIsEnforcedAndAudited() {
        when(dlt.findReplayableByEvent(eq(eventId), anyInt())).thenReturn(Optional.of(record("DLT", 2, NOW)));

        assertThatThrownBy(() -> service.replayEvent(eventId, "alice", "ADMIN", null, "ip"))
            .isInstanceOf(ReplayExceptions.Rejected.class);
        verify(kafka, never()).send(any(ProducerRecord.class));
        verify(replays).adminAudit("alice", "ADMIN", "REPLAY_EVENT", eventId.toString(), "REJECTED", "ip");
    }

    @Test
    void alreadyReplayedRecordCannotBeReplayedAgain() {
        when(dlt.find(dltId)).thenReturn(Optional.of(record("REPLAYED", 1, NOW)));
        assertThatThrownBy(() -> service.replayRecord(dltId, "alice", "ADMIN", null, "ip"))
            .isInstanceOf(ReplayExceptions.Rejected.class);
        verify(kafka, never()).send(any(ProducerRecord.class));
    }

    @Test
    void freshReplayPendingIsRejectedButStaleOneIsAllowed() {
        when(dlt.find(dltId)).thenReturn(Optional.of(record("REPLAY_PENDING", 0, NOW.minusSeconds(30))));
        assertThatThrownBy(() -> service.replayRecord(dltId, "a", "ADMIN", null, "ip"))
            .isInstanceOf(ReplayExceptions.Rejected.class);

        when(dlt.find(dltId)).thenReturn(Optional.of(record("REPLAY_PENDING", 0, NOW.minusSeconds(3600))));
        assertThat(service.replayRecord(dltId, "a", "ADMIN", null, "ip").status()).isEqualTo("PUBLISHED");
        verify(dlt).transition(dltId, "REPLAY_PENDING", "REPLAY_PENDING", false);
    }

    @Test
    void failedPublishRestoresDltStatusAndMarksRequestFailed() {
        when(dlt.findReplayableByEvent(eq(eventId), anyInt())).thenReturn(Optional.of(record("DLT", 0, NOW)));
        CompletableFuture<SendResult<String, byte[]>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker down"));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(failed);

        assertThatThrownBy(() -> service.replayEvent(eventId, "alice", "ADMIN", null, "ip"))
            .isInstanceOf(ReplayExceptions.PublishFailed.class);

        verify(replays).completeRequest(any(), eq("FAILED"), anyString());
        verify(dlt).transition(dltId, "REPLAY_PENDING", "DLT", false);
        verify(dlt, never()).transition(dltId, "REPLAY_PENDING", "REPLAYED", true);
    }

    @Test
    void bulkReplayCountsSuccessesAndFailuresAndIsCappedByConfiguredMaximum() {
        UUID other = UUID.randomUUID();
        when(dlt.listReplayableIds(eq(100), anyInt())).thenReturn(List.of(dltId, other));
        when(dlt.find(dltId)).thenReturn(Optional.of(record("DLT", 0, NOW)));
        when(dlt.find(other)).thenReturn(Optional.empty());

        BulkReplayResult r = service.replayBulk(5000, "root", "ADMIN", "bulk", "ip");

        assertThat(r.requested()).isEqualTo(2);
        assertThat(r.replayed()).isEqualTo(1);
        assertThat(r.failed()).isEqualTo(1);
        verify(replays).adminAudit(eq("root"), eq("ADMIN"), eq("REPLAY_BULK"), anyString(), eq("PARTIAL"), eq("ip"));
    }
}
