package com.kafkashield.consumer.processing;

import com.kafkashield.common.events.ProcessingStatus;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * The inbox row is the idempotency arbiter. claim() is a single atomic statement: concurrent claims of the same
 * event serialize on the row lock, and a finished event (SUCCESS or REPLAYED) is never claimed again.
 */
@Repository
public class InboxRepository {

    private final JdbcTemplate jdbc;

    public InboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** @return true if this caller may process the event; false if it was already processed. */
    public boolean claim(UUID eventId, UUID paymentId, ProcessingContext ctx) {
        int rows = jdbc.update(
                "INSERT INTO inbox_event(event_id, payment_id, topic, partition_id, kafka_offset, consumer_group, "
                        + "status, attempt_count, processing_started_at) VALUES (?, ?, ?, ?, ?, ?, 'PROCESSING', 1, now()) "
                        + "ON CONFLICT (event_id) DO UPDATE SET status = 'PROCESSING', "
                        + "attempt_count = inbox_event.attempt_count + 1, topic = EXCLUDED.topic, "
                        + "partition_id = EXCLUDED.partition_id, kafka_offset = EXCLUDED.kafka_offset, "
                        + "processing_started_at = now() "
                        + "WHERE inbox_event.status NOT IN ('SUCCESS', 'REPLAYED')",
                eventId, paymentId, ctx.topic(), ctx.partition(), ctx.offset(), ctx.consumerGroup());
        return rows == 1;
    }

    public void markSuccess(UUID eventId, boolean replayed) {
        jdbc.update("UPDATE inbox_event SET status = ?, processed_at = now(), last_error = NULL WHERE event_id = ?",
                (replayed ? ProcessingStatus.REPLAYED : ProcessingStatus.SUCCESS).name(), eventId);
    }

    /** Records a failure state outside the (rolled back) business transaction. Never downgrades a finished event. */
    public void recordFailure(UUID eventId, UUID paymentId, ProcessingContext ctx, ProcessingStatus status, String error) {
        jdbc.update(
                "INSERT INTO inbox_event(event_id, payment_id, topic, partition_id, kafka_offset, consumer_group, "
                        + "status, attempt_count, last_error) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?) "
                        + "ON CONFLICT (event_id) DO UPDATE SET status = EXCLUDED.status, last_error = EXCLUDED.last_error, "
                        + "attempt_count = inbox_event.attempt_count + 1 "
                        + "WHERE inbox_event.status NOT IN ('SUCCESS', 'REPLAYED')",
                eventId, paymentId, ctx.topic(), ctx.partition(), ctx.offset(), ctx.consumerGroup(),
                status.name(), error);
    }
}
