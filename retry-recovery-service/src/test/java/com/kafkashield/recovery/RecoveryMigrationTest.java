package com.kafkashield.recovery;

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
class RecoveryMigrationTest {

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

    private static void insertDlt(String dltRecordId) throws SQLException {
        exec("INSERT INTO dlt_record(dlt_record_id,event_id,original_topic,original_partition,original_offset,"
            + "dlt_topic,dlt_partition,dlt_offset,failure_type) VALUES ('" + dltRecordId
            + "',gen_random_uuid(),'payment-events',0,5,'payment-events-dlt',0,9,'PERMANENT')");
    }

    @Test
    void sameDltCoordinatesCannotBeRegisteredTwice() throws SQLException {
        insertDlt("33333333-3333-3333-3333-333333333333");
        // Different primary key, same topic/partition/offset: only the coordinate constraint can reject it.
        assertThatThrownBy(() -> insertDlt("66666666-6666-6666-6666-666666666666"))
            .isInstanceOf(SQLException.class).hasMessageContaining("uq_dlt_coordinates");
    }

    @Test
    void replayRequestRequiresExistingDltRecord() {
        assertThatThrownBy(() -> exec("INSERT INTO replay_request(replay_id,dlt_record_id,event_id,replay_attempt,"
            + "requested_by,requested_role) VALUES (gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),1,'u','ADMIN')"))
            .isInstanceOf(SQLException.class).hasMessageContaining("foreign key");
    }

    @Test
    void viewerRoleCannotRequestReplay() throws SQLException {
        exec("INSERT INTO dlt_record(dlt_record_id,event_id,original_topic,original_partition,original_offset,"
            + "dlt_topic,dlt_partition,dlt_offset,failure_type) VALUES ('44444444-4444-4444-4444-444444444444',"
            + "gen_random_uuid(),'payment-events',0,6,'payment-events-dlt',0,10,'TRANSIENT')");
        assertThatThrownBy(() -> exec("INSERT INTO replay_request(replay_id,dlt_record_id,event_id,replay_attempt,"
            + "requested_by,requested_role) VALUES (gen_random_uuid(),'44444444-4444-4444-4444-444444444444',"
            + "gen_random_uuid(),1,'u','VIEWER')"))
            .isInstanceOf(SQLException.class).hasMessageContaining("check constraint");
    }

}
