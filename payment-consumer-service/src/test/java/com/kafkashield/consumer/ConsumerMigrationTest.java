package com.kafkashield.consumer;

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
class ConsumerMigrationTest {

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

    private static String inbox(String eventId, String status) {
        return "INSERT INTO inbox_event(event_id,payment_id,topic,partition_id,kafka_offset,consumer_group,status) VALUES ('"
            + eventId + "',gen_random_uuid(),'payment-events',0,1,'g','" + status + "')";
    }

    @Test
    void duplicateInboxEventIsRejected() throws SQLException {
        String sql = inbox("11111111-1111-1111-1111-111111111111", "RECEIVED");
        exec(sql);
        assertThatThrownBy(() -> exec(sql)).isInstanceOf(SQLException.class).hasMessageContaining("duplicate key");
    }

    @Test
    void inboxStatusMustBeOneOfTheSevenValues() {
        assertThatThrownBy(() -> exec(inbox("55555555-5555-5555-5555-555555555555", "UNKNOWN")))
            .isInstanceOf(SQLException.class).hasMessageContaining("check constraint");
    }

    @Test
    void ledgerCannotRecordSameEntryTypeTwiceForAnEvent() throws SQLException {
        String ev = "22222222-2222-2222-2222-222222222222";
        exec("INSERT INTO account(account_id,currency,balance) VALUES ('ACC-1','USD',100)");
        exec("INSERT INTO inbox_event(event_id,payment_id,topic,partition_id,kafka_offset,consumer_group,status) "
            + "VALUES ('" + ev + "',gen_random_uuid(),'payment-events',0,2,'g','SUCCESS')");
        String debit = "INSERT INTO payment_ledger(event_id,payment_id,account_id,entry_type,amount,currency) "
            + "VALUES ('" + ev + "',gen_random_uuid(),'ACC-1','DEBIT',10,'USD')";
        exec(debit);
        assertThatThrownBy(() -> exec(debit)).isInstanceOf(SQLException.class)
            .hasMessageContaining("uq_ledger_event_entry");
    }

    @Test
    void auditOutboxPendingIndexExists() throws SQLException {
        assertThat(count("SELECT count(*) FROM pg_indexes WHERE indexname='idx_audit_outbox_pending'")).isEqualTo(1);
    }
}
