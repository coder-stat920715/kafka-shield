package com.kafkashield.recovery.replay;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.common.events.EventHeaders;
import com.kafkashield.common.events.ProcessingStatus;
import com.kafkashield.common.events.TrackingEventV1;
import com.kafkashield.recovery.config.RecoveryProperties;
import com.kafkashield.recovery.dlt.DltRecord;
import com.kafkashield.recovery.dlt.DltRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Controlled replay. The original eventId is preserved (header and payload), so if the event was in fact already
 * processed the consumer inbox rejects it as a duplicate: replay can never create a second financial effect.
 */
@Service
public class ReplayService {

    private static final Logger log = LoggerFactory.getLogger(ReplayService.class);

    private final DltRepository dlt;
    private final ReplayRepository replays;
    private final KafkaTemplate<String, byte[]> kafka;
    private final TransactionTemplate tx;
    private final RecoveryProperties props;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final Counter requested;
    private final Counter published;
    private final Counter failed;

    public ReplayService(DltRepository dlt, ReplayRepository replays, KafkaTemplate<String, byte[]> kafka,
                         TransactionTemplate tx, RecoveryProperties props, ObjectMapper mapper, Clock clock,
                         MeterRegistry registry) {
        this.dlt = dlt;
        this.replays = replays;
        this.kafka = kafka;
        this.tx = tx;
        this.props = props;
        this.mapper = mapper;
        this.clock = clock;
        this.requested = Counter.builder("kafkashield.replay.requested").register(registry);
        this.published = Counter.builder("kafkashield.replay.published").register(registry);
        this.failed = Counter.builder("kafkashield.replay.failed").register(registry);
    }

    public ReplayResult replayEvent(UUID eventId, String actor, String role, String reason, String sourceIp) {
        String result = "FAILED";
        try {
            DltRecord record = dlt.findReplayableByEvent(eventId, props.staleReplayPendingMinutes())
                    .orElseThrow(() -> new ReplayExceptions.NotFound("No replayable DLT record for event " + eventId));
            ReplayResult r = replayRecordInternal(record, actor, role, reason);
            result = "SUCCESS";
            return r;
        } catch (ReplayExceptions.Rejected | ReplayExceptions.NotFound e) {
            result = "REJECTED";
            throw e;
        } finally {
            writeAdminAudit(actor, role, "REPLAY_EVENT", eventId.toString(), result, sourceIp);
        }
    }

    public ReplayResult replayRecord(UUID dltRecordId, String actor, String role, String reason, String sourceIp) {
        String result = "FAILED";
        try {
            DltRecord record = dlt.find(dltRecordId)
                    .orElseThrow(() -> new ReplayExceptions.NotFound("DLT record " + dltRecordId + " not found"));
            ReplayResult r = replayRecordInternal(record, actor, role, reason);
            result = "SUCCESS";
            return r;
        } catch (ReplayExceptions.Rejected | ReplayExceptions.NotFound e) {
            result = "REJECTED";
            throw e;
        } finally {
            writeAdminAudit(actor, role, "REPLAY_RECORD", dltRecordId.toString(), result, sourceIp);
        }
    }

    public BulkReplayResult replayBulk(int limit, String actor, String role, String reason, String sourceIp) {
        int bounded = Math.max(1, Math.min(limit, props.bulkReplayMax()));
        List<UUID> ids = dlt.listReplayableIds(bounded, props.staleReplayPendingMinutes());
        int ok = 0;
        List<String> failures = new ArrayList<>();
        for (UUID id : ids) {
            try {
                DltRecord record = dlt.find(id).orElseThrow(() -> new ReplayExceptions.NotFound("gone"));
                replayRecordInternal(record, actor, role, reason);
                ok++;
            } catch (RuntimeException e) {
                if (failures.size() < 20) {
                    failures.add(id + ": " + e.getMessage());
                }
            }
        }
        writeAdminAudit(actor, role, "REPLAY_BULK", "limit=" + bounded + ",found=" + ids.size(),
                ok == ids.size() ? "SUCCESS" : "PARTIAL", sourceIp);
        return new BulkReplayResult(ids.size(), ok, ids.size() - ok, failures);
    }

    private ReplayResult replayRecordInternal(DltRecord record, String actor, String role, String reason) {
        if (record.replayCount() >= props.maxReplaysPerEvent()) {
            throw new ReplayExceptions.Rejected("Event " + record.eventId() + " reached the replay limit of "
                    + props.maxReplaysPerEvent());
        }
        boolean stalePending = "REPLAY_PENDING".equals(record.status())
                && record.lastUpdatedAt().isBefore(clock.instant().minus(Duration.ofMinutes(props.staleReplayPendingMinutes())));
        if (!"DLT".equals(record.status()) && !stalePending) {
            throw new ReplayExceptions.Rejected("DLT record is " + record.status() + " and cannot be replayed now");
        }

        UUID replayId = UUID.randomUUID();
        int attempt = record.replayCount() + 1;
        requested.increment();

        Boolean claimed = tx.execute(s -> {
            if (!dlt.transition(record.dltRecordId(), record.status(), "REPLAY_PENDING", false)) {
                return false;
            }
            replays.insertRequest(replayId, record.dltRecordId(), record.eventId(), attempt, actor, role, reason);
            replays.audit(replayId, actor, "REPLAY_REQUESTED", "OK", null);
            return true;
        });
        if (!Boolean.TRUE.equals(claimed)) {
            throw new ReplayExceptions.Rejected("DLT record was changed concurrently; retry the request");
        }

        try {
            kafka.send(buildReplayRecord(record, replayId, attempt)).get(props.publishTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            failed.increment();
            tx.executeWithoutResult(s -> {
                replays.completeRequest(replayId, "FAILED", e.toString());
                replays.audit(replayId, actor, "REPLAY_PUBLISH", "FAILED", null);
                dlt.transition(record.dltRecordId(), "REPLAY_PENDING", "DLT", false);
            });
            throw new ReplayExceptions.PublishFailed("Could not publish replay for event " + record.eventId(), e);
        }

        tx.executeWithoutResult(s -> {
            replays.completeRequest(replayId, "PUBLISHED", null);
            replays.audit(replayId, actor, "REPLAY_PUBLISH", "OK", null);
            dlt.transition(record.dltRecordId(), "REPLAY_PENDING", "REPLAYED", true);
        });
        published.increment();
        publishTracking(record, replayId, attempt, actor);
        log.info("Replay {} published for event {} (attempt {}) by {}", replayId, record.eventId(), attempt, actor);
        return new ReplayResult(replayId, record.eventId(), record.dltRecordId(), attempt, "PUBLISHED");
    }

    private ProducerRecord<String, byte[]> buildReplayRecord(DltRecord record, UUID replayId, int attempt) {
        DltRepository.ReplayPayload stored = dlt.loadPayload(record.dltRecordId());
        Map<String, String> headers = stored.headers();
        String key = headers.get("x-record-key");
        ProducerRecord<String, byte[]> out = new ProducerRecord<>(props.replayTopic(), null, key, stored.payload());
        headers.forEach((k, v) -> {
            boolean dropped = k.equals("x-record-key") || k.equals(EventHeaders.RETRY_ATTEMPT)
                    || k.equals(EventHeaders.RETRY_NOT_BEFORE) || k.equals(EventHeaders.FAILURE_TYPE)
                    || k.equals(EventHeaders.EXCEPTION_CLASS) || k.equals(EventHeaders.EXCEPTION_MESSAGE)
                    || k.equals(EventHeaders.REPLAY_COUNT) || k.equals("x-replay-id");
            if (!dropped) {
                out.headers().add(new RecordHeader(k, v.getBytes(StandardCharsets.UTF_8)));
            }
        });
        out.headers().add(new RecordHeader(EventHeaders.REPLAY_COUNT, String.valueOf(attempt).getBytes(StandardCharsets.UTF_8)));
        out.headers().add(new RecordHeader("x-replay-id", replayId.toString().getBytes(StandardCharsets.UTF_8)));
        return out;
    }

    /** Best effort: replay_request and replay_audit in recovery_db are the authoritative record. */
    private void publishTracking(DltRecord record, UUID replayId, int attempt, String actor) {
        try {
            Instant now = clock.instant();
            TrackingEventV1 e = new TrackingEventV1(record.eventId(), record.paymentId(), null, null,
                    record.originalTopic(), record.originalPartition(), record.originalOffset(), null,
                    ProcessingStatus.REPLAYED, attempt, null, null, null, null, null, null, now, null, null,
                    replayId.toString(), attempt, actor);
            kafka.send(props.auditTopic(), record.eventId().toString(),
                    mapper.writeValueAsString(e).getBytes(StandardCharsets.UTF_8));
        } catch (JsonProcessingException | RuntimeException ex) {
            log.warn("Could not publish replay tracking event for {}: {}", record.eventId(), ex.toString());
        }
    }

    private void writeAdminAudit(String actor, String role, String action, String target, String result, String ip) {
        try {
            replays.adminAudit(actor, role, action, target, result, ip);
        } catch (RuntimeException e) {
            log.error("ADMIN AUDIT WRITE FAILED actor={} action={} target={} result={}: {}", actor, action, target,
                    result, e.toString());
        }
    }
}
