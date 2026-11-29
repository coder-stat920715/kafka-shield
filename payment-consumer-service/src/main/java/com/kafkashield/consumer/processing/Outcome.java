package com.kafkashield.consumer.processing;

import java.time.Duration;

/** What the listener must do with the source record. */
public record Outcome(boolean done, Duration delay) {

    public static final Outcome DONE = new Outcome(true, Duration.ZERO);

    public static Outcome backoff(Duration delay) {
        return new Outcome(false, delay);
    }
}
