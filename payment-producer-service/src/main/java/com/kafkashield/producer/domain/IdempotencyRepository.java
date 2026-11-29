package com.kafkashield.producer.domain;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class IdempotencyRepository {

    public record Record(String requestHash, UUID paymentId) {
    }

    private final JdbcTemplate jdbc;

    public IdempotencyRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<Record> find(String clientId, String key) {
        return jdbc.query(
                "SELECT request_hash, payment_id FROM api_idempotency "
                        + "WHERE client_id = ? AND idempotency_key = ? AND expires_at > now()",
                (rs, n) -> new Record(rs.getString("request_hash").trim(), (UUID) rs.getObject("payment_id")),
                clientId, key).stream().findFirst();
    }

    /** Throws DuplicateKeyException when (clientId, key) already exists. */
    public void insert(String clientId, String key, String requestHash, UUID paymentId, Instant expiresAt) {
        // An expired key may be reused; remove the stale row first so the primary key does not block it.
        jdbc.update("DELETE FROM api_idempotency WHERE client_id = ? AND idempotency_key = ? AND expires_at <= now()",
                clientId, key);
        jdbc.update(
                "INSERT INTO api_idempotency(client_id, idempotency_key, request_hash, payment_id, expires_at) "
                        + "VALUES (?, ?, ?, ?, ?)",
                clientId, key, requestHash, paymentId, Timestamp.from(expiresAt));
    }

    public int purgeExpired() {
        return jdbc.update("DELETE FROM api_idempotency WHERE expires_at <= now()");
    }
}
