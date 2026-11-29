package com.kafkashield.recovery.replay;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class ReplayRepository {

    private final JdbcTemplate jdbc;

    public ReplayRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insertRequest(UUID replayId, UUID dltRecordId, UUID eventId, int attempt, String actor, String role,
                              String reason) {
        jdbc.update("INSERT INTO replay_request(replay_id, dlt_record_id, event_id, replay_attempt, requested_by, "
                + "requested_role, reason) VALUES (?, ?, ?, ?, ?, ?, ?)",
                replayId, dltRecordId, eventId, attempt, actor, role, reason);
    }

    public void completeRequest(UUID replayId, String status, String error) {
        jdbc.update("UPDATE replay_request SET status = ?, error = ?, completed_at = now() WHERE replay_id = ?",
                status, error == null ? null : (error.length() > 1000 ? error.substring(0, 1000) : error), replayId);
    }

    public void audit(UUID replayId, String actor, String action, String outcome, String detailJson) {
        jdbc.update("INSERT INTO replay_audit(replay_id, actor, action, outcome, detail) VALUES (?, ?, ?, ?, ?::jsonb)",
                replayId, actor, action, outcome, detailJson);
    }

    public void adminAudit(String actor, String role, String action, String target, String result, String sourceIp) {
        jdbc.update("INSERT INTO admin_audit_log(actor, role, action, target, result, source_ip) VALUES (?, ?, ?, ?, ?, ?)",
                actor, role, action, target, result, sourceIp);
    }
}
