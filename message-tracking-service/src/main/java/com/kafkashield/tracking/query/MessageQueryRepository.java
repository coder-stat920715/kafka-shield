package com.kafkashield.tracking.query;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class MessageQueryRepository {

    private static final String COLUMNS = "event_id, payment_id, correlation_id, trace_id, topic, partition_id, "
            + "kafka_offset, consumer_group, producer_timestamp, consumer_timestamp, processing_start_timestamp, "
            + "processing_end_timestamp, processing_status, retry_count, exception_type, error_message, "
            + "last_updated_timestamp";

    private static final RowMapper<MessageView> MAPPER = (rs, n) -> new MessageView(
            (UUID) rs.getObject("event_id"), (UUID) rs.getObject("payment_id"), rs.getString("correlation_id"),
            rs.getString("trace_id"), rs.getString("topic"), (Integer) rs.getObject("partition_id"),
            (Long) rs.getObject("kafka_offset"), rs.getString("consumer_group"),
            instant(rs.getTimestamp("producer_timestamp")), instant(rs.getTimestamp("consumer_timestamp")),
            instant(rs.getTimestamp("processing_start_timestamp")), instant(rs.getTimestamp("processing_end_timestamp")),
            rs.getString("processing_status"), rs.getInt("retry_count"), rs.getString("exception_type"),
            rs.getString("error_message"), instant(rs.getTimestamp("last_updated_timestamp")));

    private final JdbcTemplate jdbc;

    public MessageQueryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    private static java.time.Instant instant(Timestamp t) {
        return t == null ? null : t.toInstant();
    }

    public Optional<MessageView> findById(UUID eventId) {
        return jdbc.query("SELECT " + COLUMNS + " FROM message_tracking WHERE event_id = ?", MAPPER, eventId)
                .stream().findFirst();
    }

    public List<HistoryEntry> history(UUID eventId) {
        List<HistoryEntry> out = new ArrayList<>();
        out.addAll(jdbc.query("SELECT status, topic, exception_type, error_message, occurred_at "
                + "FROM message_processing_history WHERE event_id = ?",
                (rs, n) -> new HistoryEntry("PROCESSING", rs.getTimestamp("occurred_at").toInstant(),
                        rs.getString("status"), rs.getString("topic"), rs.getString("exception_type"),
                        rs.getString("error_message"), null), eventId));
        out.addAll(jdbc.query("SELECT retry_attempt, retry_topic, outcome, exception_type, error_message, occurred_at "
                + "FROM message_retry_history WHERE event_id = ?",
                (rs, n) -> new HistoryEntry("RETRY", rs.getTimestamp("occurred_at").toInstant(),
                        rs.getString("outcome"), rs.getString("retry_topic"), rs.getString("exception_type"),
                        rs.getString("error_message"), "attempt " + rs.getInt("retry_attempt")), eventId));
        out.addAll(jdbc.query("SELECT dlt_topic, failure_type, exception_type, error_message, occurred_at "
                + "FROM message_dlt_history WHERE event_id = ?",
                (rs, n) -> new HistoryEntry("DLT", rs.getTimestamp("occurred_at").toInstant(), "DLT",
                        rs.getString("dlt_topic"), rs.getString("exception_type"), rs.getString("error_message"),
                        rs.getString("failure_type")), eventId));
        out.addAll(jdbc.query("SELECT replay_id, replay_attempt, requested_by, outcome, occurred_at "
                + "FROM message_replay_history WHERE event_id = ?",
                (rs, n) -> new HistoryEntry("REPLAY", rs.getTimestamp("occurred_at").toInstant(),
                        rs.getString("outcome"), null, null, null,
                        "replay " + rs.getObject("replay_id") + " attempt " + rs.getInt("replay_attempt")
                                + " by " + rs.getString("requested_by")), eventId));
        out.sort(Comparator.comparing(HistoryEntry::occurredAt));
        return out;
    }

    public PageResponse<MessageView> search(SearchCriteria c, List<String> statusIn, int page, int size, SortSpec sort) {
        StringBuilder where = new StringBuilder(" WHERE 1=1");
        List<Object> args = new ArrayList<>();
        if (c.paymentId() != null) {
            where.append(" AND payment_id = ?");
            args.add(c.paymentId());
        }
        if (c.correlationId() != null) {
            where.append(" AND correlation_id = ?");
            args.add(c.correlationId());
        }
        if (c.status() != null) {
            where.append(" AND processing_status = ?");
            args.add(c.status());
        }
        if (statusIn != null && !statusIn.isEmpty()) {
            where.append(" AND processing_status IN (").append("?,".repeat(statusIn.size()), 0, statusIn.size() * 2 - 1).append(")");
            args.addAll(statusIn);
        }
        if (c.topic() != null) {
            where.append(" AND topic = ?");
            args.add(c.topic());
        }
        if (c.from() != null) {
            where.append(" AND last_updated_timestamp >= ?");
            args.add(Timestamp.from(c.from()));
        }
        if (c.to() != null) {
            where.append(" AND last_updated_timestamp <= ?");
            args.add(Timestamp.from(c.to()));
        }
        Long total = jdbc.queryForObject("SELECT count(*) FROM message_tracking" + where, Long.class, args.toArray());
        List<Object> pageArgs = new ArrayList<>(args);
        pageArgs.add(size);
        pageArgs.add((long) page * size);
        List<MessageView> rows = jdbc.query("SELECT " + COLUMNS + " FROM message_tracking" + where
                + " ORDER BY " + sort.column() + " " + sort.direction() + ", event_id LIMIT ? OFFSET ?",
                MAPPER, pageArgs.toArray());
        return PageResponse.of(rows, page, size, total == null ? 0 : total);
    }

    public Map<String, Object> statistics() {
        Map<String, Object> out = new LinkedHashMap<>();
        Map<String, Long> byStatus = new LinkedHashMap<>();
        jdbc.query("SELECT processing_status, count(*) AS n FROM message_tracking GROUP BY processing_status "
                + "ORDER BY processing_status", rs -> {
                    byStatus.put(rs.getString(1), rs.getLong(2));
                });
        out.put("countByStatus", byStatus);
        out.put("total", byStatus.values().stream().mapToLong(Long::longValue).sum());
        out.put("failedLast24h", jdbc.queryForObject("SELECT count(*) FROM message_tracking WHERE processing_status "
                + "IN ('FAILED','RETRY_PENDING','DLT') AND last_updated_timestamp >= now() - interval '24 hours'", Long.class));
        out.put("avgProcessingMillis", jdbc.queryForObject("SELECT COALESCE(avg(EXTRACT(EPOCH FROM "
                + "(processing_end_timestamp - processing_start_timestamp)) * 1000), 0) FROM message_tracking "
                + "WHERE processing_status IN ('SUCCESS','REPLAYED') AND processing_end_timestamp IS NOT NULL "
                + "AND processing_start_timestamp IS NOT NULL", Double.class));
        out.put("oldestUnresolvedAgeSeconds", jdbc.queryForObject("SELECT COALESCE(EXTRACT(EPOCH FROM "
                + "(now() - min(last_updated_timestamp))), 0) FROM message_tracking WHERE processing_status "
                + "IN ('RECEIVED','PROCESSING','RETRY_PENDING','FAILED','DLT')", Double.class));
        return out;
    }
}
