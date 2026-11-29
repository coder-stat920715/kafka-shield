package com.kafkashield.notification.alert;

public enum Transition {
    NONE,
    /** First breach of an incident: notify once. */
    FIRED,
    /** Incident still open after the reminder interval. */
    REPEATED,
    /** Back to normal: send the recovery notification. */
    RECOVERED
}
