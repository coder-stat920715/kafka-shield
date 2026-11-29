package com.kafkashield.consumer.audit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.common.events.TrackingEventV1;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class AuditOutboxRepository {

    public record Pending(long id, UUID eventId, String payload) {
    }

    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;

    public AuditOutboxRepository(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    /** Joins the caller's transaction, so the audit row commits atomically with the business change. */
    public void insert(TrackingEventV1 event) {
        try {
            jdbc.update("INSERT INTO audit_outbox(event_id, event_type, payload) VALUES (?, ?, ?::jsonb)",
                    event.eventId(), event.status().name(), mapper.writeValueAsString(event));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize tracking event", e);
        }
    }

    public List<Pending> lockPending(int limit) {
        return jdbc.query("SELECT id, event_id, payload::text AS payload FROM audit_outbox "
                        + "WHERE status = 'PENDING' ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED",
                (rs, n) -> new Pending(rs.getLong("id"), (UUID) rs.getObject("event_id"), rs.getString("payload")),
                limit);
    }

    public void markPublished(List<Pending> rows) {
        List<Object[]> args = new ArrayList<>(rows.size());
        for (Pending p : rows) {
            args.add(new Object[] {p.id()});
        }
        jdbc.batchUpdate("UPDATE audit_outbox SET status = 'PUBLISHED', published_at = now() WHERE id = ?", args);
    }
}
