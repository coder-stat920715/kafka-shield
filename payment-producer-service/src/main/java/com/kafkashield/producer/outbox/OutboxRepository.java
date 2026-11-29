package com.kafkashield.producer.outbox;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class OutboxRepository {

    public record EventView(UUID eventId, String topic, String partitionKey, String status,
                            int attempts, String lastError, java.time.Instant createdAt,
                            java.time.Instant publishedAt) {
    }

    public record PendingStats(long pending, double oldestAgeSeconds) {
    }

    private static final String INSERT_SQL =
            "INSERT INTO outbox_event(event_id, aggregate_id, topic, partition_key, payload, headers) "
                    + "VALUES (?, ?, ?, ?, ?, ?::jsonb)";

    private final JdbcTemplate jdbc;

    public OutboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(OutboxMessage m) {
        jdbc.update(INSERT_SQL, m.eventId(), m.aggregateId(), m.topic(), m.partitionKey(), m.payload(), m.headersJson());
    }

    public void insertBatch(List<OutboxMessage> messages) {
        List<Object[]> args = new ArrayList<>(messages.size());
        for (OutboxMessage m : messages) {
            args.add(new Object[] {m.eventId(), m.aggregateId(), m.topic(), m.partitionKey(), m.payload(), m.headersJson()});
        }
        jdbc.batchUpdate(INSERT_SQL, args);
    }

    /** Must run inside a transaction: FOR UPDATE SKIP LOCKED lets several relay instances share the table. */
    public List<PendingOutboxRow> lockPending(int limit) {
        return jdbc.query(
                "SELECT event_id, aggregate_id, topic, partition_key, payload, headers::text AS headers "
                        + "FROM outbox_event WHERE status = 'PENDING' ORDER BY sequence LIMIT ? FOR UPDATE SKIP LOCKED",
                (rs, n) -> new PendingOutboxRow(
                        (UUID) rs.getObject("event_id"),
                        (UUID) rs.getObject("aggregate_id"),
                        rs.getString("topic"),
                        rs.getString("partition_key"),
                        rs.getBytes("payload"),
                        rs.getString("headers")),
                limit);
    }

    public void markPublished(List<PendingOutboxRow> rows) {
        if (rows.isEmpty()) {
            return;
        }
        List<Object[]> outboxArgs = new ArrayList<>(rows.size());
        List<Object[]> paymentArgs = new ArrayList<>(rows.size());
        for (PendingOutboxRow r : rows) {
            outboxArgs.add(new Object[] {r.eventId()});
            paymentArgs.add(new Object[] {r.aggregateId()});
        }
        jdbc.batchUpdate("UPDATE outbox_event SET status = 'PUBLISHED', published_at = now(), "
                + "attempts = attempts + 1, last_error = NULL WHERE event_id = ?", outboxArgs);
        jdbc.batchUpdate("UPDATE payment SET status = 'PUBLISHED', updated_at = now(), version = version + 1 "
                + "WHERE payment_id = ? AND status = 'ACCEPTED'", paymentArgs);
    }

    /** The row stays PENDING so the next poll retries it. */
    public void markAttemptFailed(UUID eventId, String error) {
        jdbc.update("UPDATE outbox_event SET attempts = attempts + 1, last_error = ? WHERE event_id = ?",
                truncate(error), eventId);
    }

    public List<EventView> findByAggregate(UUID paymentId) {
        return jdbc.query(
                "SELECT event_id, topic, partition_key, status, attempts, last_error, created_at, published_at "
                        + "FROM outbox_event WHERE aggregate_id = ? ORDER BY sequence",
                (rs, n) -> new EventView(
                        (UUID) rs.getObject("event_id"),
                        rs.getString("topic"),
                        rs.getString("partition_key"),
                        rs.getString("status"),
                        rs.getInt("attempts"),
                        rs.getString("last_error"),
                        rs.getTimestamp("created_at").toInstant(),
                        rs.getTimestamp("published_at") == null ? null : rs.getTimestamp("published_at").toInstant()),
                paymentId);
    }

    public PendingStats pendingStats() {
        return jdbc.queryForObject(
                "SELECT count(*) AS pending, "
                        + "COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0) AS age "
                        + "FROM outbox_event WHERE status = 'PENDING'",
                (rs, n) -> new PendingStats(rs.getLong("pending"), rs.getDouble("age")));
    }

    private static String truncate(String s) {
        if (s == null) {
            return null;
        }
        return s.length() <= 1000 ? s : s.substring(0, 1000);
    }
}
