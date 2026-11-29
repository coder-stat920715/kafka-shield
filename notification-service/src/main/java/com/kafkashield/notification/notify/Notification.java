package com.kafkashield.notification.notify;

import com.kafkashield.notification.alert.Transition;
import java.time.Instant;

public record Notification(String ruleId, String description, String severity, Transition transition, double value,
                           double threshold, Instant at) {

    public String text() {
        String verb = switch (transition) {
            case FIRED -> "FIRING";
            case REPEATED -> "STILL FIRING";
            case RECOVERED -> "RECOVERED";
            default -> "NOOP";
        };
        return "[" + severity + "] " + verb + ": " + description + " (value=" + value + ", threshold=" + threshold
                + ", rule=" + ruleId + ")";
    }
}
