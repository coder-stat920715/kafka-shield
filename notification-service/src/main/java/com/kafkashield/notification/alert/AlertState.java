package com.kafkashield.notification.alert;

import java.time.Instant;

public record AlertState(String ruleId, String state, Instant firstFiredAt, Instant lastNotifiedAt, Double lastValue,
                         Instant resolvedAt, int notificationCount) {

    public boolean isFiring() {
        return "FIRING".equals(state);
    }
}
