package com.kafkashield.recovery.dlt;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class DltRepository {

    public record ReplayPayload(byte[] payload, Map<String, String> headers) {
    }

    private static final TypeReference<Map<String, String>> MAP = new TypeReference<>() { };

    private static final String COLUMNS = "dlt_record_id, event_id, payment_id, status, original_topic, "
            + "original_partition, original_offset, dlt_topic, dlt_partition, dlt_offset, failure_type, "
            + "exception_type, error_message, replay_count, first_seen_at, last_updated_at";

    private static final RowMapper<DltRecord> MAPPER = (rs, n) -> new DltRecord(
            (UUID) rs.getObject("dlt_record_id"), (UUID) rs.getObject("event_id"), (UUID) rs.getObject("payment_id"),
            rs.getString("status"), rs.getString("original_topic"), rs.getInt("original_partition"),
            rs.getLong("original_offset"), rs.getString("dlt_topic"), rs.getInt("dlt_partition"),
            rs.getLong("dlt_offset"), rs.getString("failure_type"), rs.getString("exception_type"),
            rs.getString("error_message"), rs.getInt("replay_count"), rs.getTimestamp("first_seen_at").toInstant(),
            rs.getTimestamp("last_updated_at").toInstant());

    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;

    public DltRepository(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    /** Idempotent on the DLT coordinates, so a redelivered DLT record is registered once. */
    public boolean insertIfAbsent(DltRecord r, byte[] payload, Map<String, String> headers) {
        try {
            return jdbc.update(
                    "INSERT INTO dlt_record(dlt_record_id, event_id, payment_id, original_topic, original_partition, "
                            + "original_offset, dlt_topic, dlt_partition, dlt_offset, failure_type, exception_type, "
                            + "error_message, payload, headers, replay_count) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?) "
                            + "ON CONFLICT (dlt_topic, dlt_partition, dlt_offset) DO NOTHING",
                    r.dltRecordId(), r.eventId(), r.paymentId(), r.originalTopic(), r.originalPartition(),
                    r.originalOffset(), r.dltTopic(), r.dltPartition(), r.dltOffset(), r.failureType(),
                    r.exceptionType(), r.errorMessage(), payload, mapper.writeValueAsString(headers),
                    r.replayCount()) == 1;
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize headers", e);
        }
    }

    public Optional<DltRecord> find(UUID id) {
        return jdbc.query("SELECT " + COLUMNS + " FROM dlt_record WHERE dlt_record_id = ?", MAPPER, id).stream().findFirst();
    }

    /** Latest DLT record of an event that can be replayed now (DLT, or REPLAY_PENDING that went stale). */
    public Optional<DltRecord> findReplayableByEvent(UUID eventId, int staleMinutes) {
        return jdbc.query("SELECT " + COLUMNS + " FROM dlt_record WHERE event_id = ? AND (status = 'DLT' OR "
                        + "(status = 'REPLAY_PENDING' AND last_updated_at < now() - make_interval(mins => ?))) "
                        + "ORDER BY first_seen_at DESC LIMIT 1", MAPPER, eventId, staleMinutes)
                .stream().findFirst();
    }

    public List<DltRecord> listByStatus(String status, int limit, int offset) {
        return jdbc.query("SELECT " + COLUMNS + " FROM dlt_record WHERE status = ? "
                + "ORDER BY first_seen_at DESC LIMIT ? OFFSET ?", MAPPER, status, limit, offset);
    }

    public long countByStatus(String status) {
        Long n = jdbc.queryForObject("SELECT count(*) FROM dlt_record WHERE status = ?", Long.class, status);
        return n == null ? 0 : n;
    }

    public List<UUID> listReplayableIds(int limit, int staleMinutes) {
        return jdbc.query("SELECT dlt_record_id FROM dlt_record WHERE status = 'DLT' OR "
                        + "(status = 'REPLAY_PENDING' AND last_updated_at < now() - make_interval(mins => ?)) "
                        + "ORDER BY first_seen_at LIMIT ?",
                (rs, n) -> (UUID) rs.getObject(1), staleMinutes, limit);
    }

    public ReplayPayload loadPayload(UUID id) {
        return jdbc.queryForObject("SELECT payload, headers::text AS headers FROM dlt_record WHERE dlt_record_id = ?",
                (rs, n) -> {
                    try {
                        return new ReplayPayload(rs.getBytes("payload"), mapper.readValue(rs.getString("headers"), MAP));
                    } catch (JsonProcessingException e) {
                        throw new IllegalStateException("Corrupt stored headers for " + id, e);
                    }
                }, id);
    }

    /** Optimistic transition: succeeds only if the record is still in the expected status. */
    public boolean transition(UUID id, String from, String to, boolean bumpReplayCount) {
        return jdbc.update("UPDATE dlt_record SET status = ?, last_updated_at = now(), version = version + 1, "
                        + "replay_count = replay_count + ? WHERE dlt_record_id = ? AND status = ?",
                to, bumpReplayCount ? 1 : 0, id, from) == 1;
    }
}
