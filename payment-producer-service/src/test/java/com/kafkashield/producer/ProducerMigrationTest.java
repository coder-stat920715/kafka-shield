package com.kafkashield.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Requires Docker. Skipped (not passed) when Docker is unavailable. */
@Testcontainers(disabledWithoutDocker = true)
class ProducerMigrationTest {

    @Container
    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:17");

    @BeforeAll
    static void migrate() {
        Flyway.configure()
            .dataSource(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword())
            .locations("classpath:db/migration")
            .load()
            .migrate();
    }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword());
    }

    private static void exec(String sql) throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }

    private static long count(String sql) throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement(); ResultSet r = s.executeQuery(sql)) {
            r.next();
            return r.getLong(1);
        }
    }

    @Test
    void allTablesExist() throws SQLException {
        assertThat(count("SELECT count(*) FROM information_schema.tables WHERE table_schema='public' "
            + "AND table_name IN ('payment','outbox_event','api_idempotency','bulk_job')")).isEqualTo(4);
    }

    @Test
    void nonPositiveAmountIsRejected() {
        assertThatThrownBy(() -> exec("INSERT INTO payment(payment_id,payer_account_id,payee_account_id,amount,currency,correlation_id) "
            + "VALUES (gen_random_uuid(),'A','B',0,'USD','c-1')"))
            .isInstanceOf(SQLException.class).hasMessageContaining("check constraint");
    }

    @Test
    void outboxStatusIsConstrainedAndPendingIndexExists() throws SQLException {
        assertThatThrownBy(() -> exec("INSERT INTO outbox_event(event_id,aggregate_id,topic,partition_key,payload,status) "
            + "VALUES (gen_random_uuid(),gen_random_uuid(),'t','k','\\x00','BOGUS')"))
            .isInstanceOf(SQLException.class).hasMessageContaining("check constraint");
        assertThat(count("SELECT count(*) FROM pg_indexes WHERE indexname='idx_outbox_pending' "
            + "AND indexdef LIKE '%WHERE%PENDING%'")).isEqualTo(1);
    }

    @Test
    void apiIdempotencyKeyIsUniquePerClient() throws SQLException {
        String insert = "INSERT INTO api_idempotency(client_id,idempotency_key,request_hash,expires_at) "
            + "VALUES ('client-1','key-1','" + "a".repeat(64) + "', now() + interval '1 day')";
        exec(insert);
        assertThatThrownBy(() -> exec(insert)).isInstanceOf(SQLException.class).hasMessageContaining("duplicate key");
    }
}
