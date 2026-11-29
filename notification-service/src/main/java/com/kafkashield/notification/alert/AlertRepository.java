package com.kafkashield.notification.alert;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class AlertRepository {

    private final JdbcTemplate jdbc;

    public AlertRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public List<AlertRule> rules() {
        return jdbc.query("SELECT rule_id, description, metric, comparison, threshold, window_seconds, severity, enabled "
                        + "FROM alert_rule ORDER BY rule_id",
                (rs, n) -> new AlertRule(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
                        rs.getBigDecimal(5), rs.getInt(6), rs.getString(7), rs.getBoolean(8)));
    }

    public AlertState state(String ruleId) {
        return jdbc.query("SELECT rule_id, state, first_fired_at, last_notified_at, last_value, resolved_at, "
                        + "notification_count FROM alert_state WHERE rule_id = ?",
                (rs, n) -> new AlertState(rs.getString(1), rs.getString(2), instant(rs.getTimestamp(3)),
                        instant(rs.getTimestamp(4)), (Double) rs.getObject(5), instant(rs.getTimestamp(6)), rs.getInt(7)),
                ruleId).stream().findFirst().orElse(new AlertState(ruleId, "OK", null, null, null, null, 0));
    }

    public List<AlertState> activeStates() {
        return jdbc.query("SELECT rule_id, state, first_fired_at, last_notified_at, last_value, resolved_at, "
                        + "notification_count FROM alert_state WHERE state = 'FIRING' ORDER BY first_fired_at",
                (rs, n) -> new AlertState(rs.getString(1), rs.getString(2), instant(rs.getTimestamp(3)),
                        instant(rs.getTimestamp(4)), (Double) rs.getObject(5), instant(rs.getTimestamp(6)), rs.getInt(7)));
    }

    public void apply(String ruleId, Transition t, double value, Instant now, String channels) {
        Timestamp ts = Timestamp.from(now);
        switch (t) {
            case FIRED -> jdbc.update("INSERT INTO alert_state(rule_id, state, first_fired_at, last_notified_at, last_value, "
                    + "notification_count, updated_at) VALUES (?, 'FIRING', ?, ?, ?, 1, ?) "
                    + "ON CONFLICT (rule_id) DO UPDATE SET state = 'FIRING', first_fired_at = EXCLUDED.first_fired_at, "
                    + "last_notified_at = EXCLUDED.last_notified_at, last_value = EXCLUDED.last_value, "
                    + "resolved_at = NULL, notification_count = 1, updated_at = EXCLUDED.updated_at",
                    ruleId, ts, ts, value, ts);
            case REPEATED -> jdbc.update("UPDATE alert_state SET last_notified_at = ?, last_value = ?, "
                    + "notification_count = notification_count + 1, updated_at = ? WHERE rule_id = ?", ts, value, ts, ruleId);
            case RECOVERED -> jdbc.update("UPDATE alert_state SET state = 'OK', resolved_at = ?, last_value = ?, "
                    + "updated_at = ? WHERE rule_id = ?", ts, value, ts, ruleId);
            default -> { }
        }
        if (t != Transition.NONE) {
            jdbc.update("INSERT INTO alert_history(rule_id, transition, value, channels, occurred_at) "
                    + "VALUES (?, ?, ?, ?, ?)", ruleId, t == Transition.FIRED ? "FIRED"
                    : t == Transition.REPEATED ? "REPEATED" : "RECOVERED", value, channels, ts);
        }
    }

    public List<java.util.Map<String, Object>> history(int limit) {
        return jdbc.queryForList("SELECT rule_id, transition, value, channels, occurred_at FROM alert_history "
                + "ORDER BY occurred_at DESC LIMIT ?", limit);
    }

    public Optional<AlertRule> updateRule(String ruleId, BigDecimal threshold, Boolean enabled, Integer windowSeconds) {
        int rows = jdbc.update("UPDATE alert_rule SET threshold = COALESCE(?, threshold), enabled = COALESCE(?, enabled), "
                + "window_seconds = COALESCE(?, window_seconds), updated_at = now() WHERE rule_id = ?",
                threshold, enabled, windowSeconds, ruleId);
        return rows == 0 ? Optional.empty() : rules().stream().filter(r -> r.ruleId().equals(ruleId)).findFirst();
    }

    private static Instant instant(Timestamp t) {
        return t == null ? null : t.toInstant();
    }
}
