package com.kafkashield.notification;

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
class NotificationMigrationTest {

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
    void tenDefaultRulesAreSeededWithMatchingState() throws SQLException {
        assertThat(count("SELECT count(*) FROM alert_rule")).isEqualTo(10);
        assertThat(count("SELECT count(*) FROM alert_state WHERE state='OK'")).isEqualTo(10);
    }

    @Test
    void ruleComparisonIsConstrained() {
        assertThatThrownBy(() -> exec("INSERT INTO alert_rule(rule_id,description,metric,comparison,threshold,"
            + "window_seconds,severity) VALUES ('X','d','m','EQ',1,60,'WARNING')")).isInstanceOf(SQLException.class);
    }

    @Test
    void alertStateRequiresKnownRule() {
        assertThatThrownBy(() -> exec("INSERT INTO alert_state(rule_id) VALUES ('NO_SUCH_RULE')"))
            .isInstanceOf(SQLException.class);
    }
}
