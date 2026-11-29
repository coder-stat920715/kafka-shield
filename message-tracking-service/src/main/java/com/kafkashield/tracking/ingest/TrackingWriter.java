package com.kafkashield.tracking.ingest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.common.events.ProcessingStatus;
import com.kafkashield.common.events.TrackingEventV1;
import com.kafkashield.tracking.config.TrackingProperties;

import java.io.IOException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Applies audit events to the read model and the history tables. A stale event never overwrites a newer state
 * (the upsert is guarded by lastUpdated). History rows are append-only so earlier errors are never lost.
 * Redelivery after a crash can append a duplicate history row; the read model stays correct.
 */
@Component
public class TrackingWriter {

    private static final String UPSERT =
            "INSERT INTO message_tracking(event_id, payment_id, correlation_id, trace_id, topic, partition_id, "
                    + "kafka_offset, consumer_group, producer_timestamp, consumer_timestamp, "
                    + "processing_start_timestamp, processing_end_timestamp, processing_status, retry_count, "
                    + "exception_type, error_message, last_updated_timestamp) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                    + "ON CONFLICT (event_id) DO UPDATE SET "
                    + "payment_id = COALESCE(EXCLUDED.payment_id, message_tracking.payment_id), "
                    + "correlation_id = COALESCE(EXCLUDED.correlation_id, message_tracking.correlation_id), "
                    + "trace_id = COALESCE(EXCLUDED.trace_id, message_tracking.trace_id), "
                    + "topic = EXCLUDED.topic, partition_id = EXCLUDED.partition_id, kafka_offset = EXCLUDED.kafka_offset, "
                    + "consumer_group = COALESCE(EXCLUDED.consumer_group, message_tracking.consumer_group), "
                    + "producer_timestamp = COALESCE(EXCLUDED.producer_timestamp, message_tracking.producer_timestamp), "
                    + "consumer_timestamp = COALESCE(EXCLUDED.consumer_timestamp, message_tracking.consumer_timestamp), "
                    + "processing_start_timestamp = COALESCE(EXCLUDED.processing_start_timestamp, message_tracking.processing_start_timestamp), "
                    + "processing_end_timestamp = COALESCE(EXCLUDED.processing_end_timestamp, message_tracking.processing_end_timestamp), "
                    + "processing_status = EXCLUDED.processing_status, "
                    + "retry_count = GREATEST(message_tracking.retry_count, EXCLUDED.retry_count), "
                    + "exception_type = COALESCE(EXCLUDED.exception_type, message_tracking.exception_type), "
                    + "error_message = COALESCE(EXCLUDED.error_message, message_tracking.error_message), "
                    + "last_updated_timestamp = EXCLUDED.last_updated_timestamp "
                    + "WHERE message_tracking.last_updated_timestamp <= EXCLUDED.last_updated_timestamp";

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final TrackingProperties props;

    public TrackingWriter(JdbcTemplate jdbc, TransactionTemplate tx, TrackingProperties props) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.props = props;
    }

    /** One transaction per batch. Throws on database failure so the caller can leave the offsets uncommitted. */
    public void writeBatch(List<TrackingEventV1> events) {
        tx.executeWithoutResult(s -> events.forEach(this::apply));
    }

    void apply(TrackingEventV1 e) {
        Timestamp occurred = Timestamp.from(e.occurredAt() == null ? Instant.now() : e.occurredAt());
        boolean isReplayEvent = e.replayId() != null;

        if (isReplayEvent) {
            jdbc.update("UPDATE message_tracking SET last_updated_timestamp = ? WHERE event_id = ? "
                    + "AND last_updated_timestamp <= ?", occurred, e.eventId(), occurred);
            jdbc.update("INSERT INTO message_processing_history(event_id, status, topic, partition_id, kafka_offset, "
                    + "occurred_at) VALUES (?, 'REPLAY_PUBLISHED', ?, ?, ?, ?)",
                    e.eventId(), e.topic(), e.partition(), e.offset(), occurred);
            jdbc.update("INSERT INTO message_replay_history(event_id, replay_id, replay_attempt, requested_by, outcome, "
                    + "occurred_at) VALUES (?, ?, ?, ?, 'PUBLISHED', ?)",
                    e.eventId(), UUID.fromString(e.replayId()), e.replayAttempt() == null ? 1 : e.replayAttempt(),
                    e.actor() == null ? "unknown" : e.actor(), occurred);
            return;
        }

        jdbc.update(UPSERT, e.eventId(), e.paymentId(), e.correlationId(), e.traceId(), e.topic(), e.partition(),
                e.offset(), e.consumerGroup(), ts(e.producerTimestamp()), ts(e.consumerTimestamp()),
                ts(e.processingStartTimestamp()), ts(e.processingEndTimestamp()), e.status().name(), e.retryCount(),
                e.exceptionType(), e.errorMessage(), occurred);

        jdbc.update("INSERT INTO message_processing_history(event_id, status, topic, partition_id, kafka_offset, "
                + "consumer_group, exception_type, error_message, occurred_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                e.eventId(), e.status().name(), e.topic(), e.partition(), e.offset(), e.consumerGroup(),
                e.exceptionType(), e.errorMessage(), occurred);

        if (e.status() == ProcessingStatus.RETRY_PENDING) {
            jdbc.update("INSERT INTO message_retry_history(event_id, retry_attempt, retry_topic, outcome, "
                    + "exception_type, error_message, occurred_at) VALUES (?, ?, ?, 'SCHEDULED', ?, ?, ?)",
                    e.eventId(), e.retryCount() + 1, e.retryTopic() == null ? "unknown" : e.retryTopic(),
                    e.exceptionType(), e.errorMessage(), occurred);
        } else if (e.status() == ProcessingStatus.DLT) {
            jdbc.update("INSERT INTO message_dlt_history(event_id, dlt_topic, original_topic, original_partition, "
                    + "original_offset, failure_type, exception_type, error_message, occurred_at) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    e.eventId(), props.dltTopic(), e.topic(), e.partition(), e.offset(), e.failureType(),
                    e.exceptionType(), e.errorMessage(), occurred);
        }
    }

    private static Timestamp ts(Instant i) {
        return i == null ? null : Timestamp.from(i);
    }

    /** Helper used by the listener to turn a payload into an event. */
    public static TrackingEventV1 parse(ObjectMapper mapper, byte[] value) throws IOException {
        TrackingEventV1 e = mapper.readValue(value, TrackingEventV1.class);
        if (e.eventId() == null || e.status() == null) {
            throw new IllegalArgumentException("eventId and status are required");
        }
        return e;
    }
}
