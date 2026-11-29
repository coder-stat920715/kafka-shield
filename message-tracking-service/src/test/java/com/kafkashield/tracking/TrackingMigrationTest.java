package com.kafkashield.tracking;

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
class TrackingMigrationTest {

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
    void requiredTablesExist() throws SQLException {
        assertThat(count("SELECT count(*) FROM information_schema.tables WHERE table_schema='public' AND table_name IN "
            + "('message_tracking','message_processing_history','message_retry_history',"
            + "'message_dlt_history','message_replay_history')")).isEqualTo(5);
    }

    @Test
    void historyRowsLandInPartitionsAndOutOfRangeRowsUseDefault() throws SQLException {
        exec("INSERT INTO message_processing_history(event_id,status,occurred_at) VALUES (gen_random_uuid(),'RECEIVED',now())");
        exec("INSERT INTO message_processing_history(event_id,status,occurred_at) "
            + "VALUES (gen_random_uuid(),'RECEIVED',timestamptz '2001-01-01 00:00:00+00')");
        assertThat(count("SELECT count(*) FROM message_processing_history_default")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM message_processing_history")).isGreaterThanOrEqualTo(2);
    }

    @Test
    void retentionFunctionDropsOnlyOldMonthlyPartitions() throws SQLException {
        exec("SELECT ensure_month_partition('message_retry_history', date '2001-01-01')");
        assertThat(count("SELECT count(*) FROM pg_class WHERE relname='message_retry_history_200101'")).isEqualTo(1);
        assertThat(count("SELECT drop_old_partitions('message_retry_history', 3)")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM pg_class WHERE relname='message_retry_history_200101'")).isZero();
        assertThat(count("SELECT count(*) FROM pg_class WHERE relname='message_retry_history_default'")).isEqualTo(1);
    }

    @Test
    void trackingStatusIsConstrained() {
        assertThatThrownBy(() -> exec("INSERT INTO message_tracking(event_id,processing_status) "
            + "VALUES (gen_random_uuid(),'NOPE')")).isInstanceOf(SQLException.class);
    }
}
