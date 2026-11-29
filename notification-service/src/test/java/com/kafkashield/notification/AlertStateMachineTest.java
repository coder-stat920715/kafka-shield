package com.kafkashield.notification;

import static org.assertj.core.api.Assertions.assertThat;

import com.kafkashield.notification.alert.AlertState;
import com.kafkashield.notification.alert.AlertStateMachine;
import com.kafkashield.notification.alert.Transition;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class AlertStateMachineTest {

    private static final Instant NOW = Instant.parse("2026-11-28T10:00:00Z");
    private static final Duration HOUR = Duration.ofHours(1);

    private static AlertState ok() {
        return new AlertState("R", "OK", null, null, null, null, 0);
    }

    private static AlertState firing(Instant lastNotified) {
        return new AlertState("R", "FIRING", NOW.minusSeconds(7200), lastNotified, 5.0, null, 1);
    }

    @Test
    void firstBreachFiresOnce() {
        assertThat(AlertStateMachine.next(true, ok(), NOW, HOUR)).isEqualTo(Transition.FIRED);
    }

    @Test
    void continuousBreachIsDeduplicated() {
        assertThat(AlertStateMachine.next(true, firing(NOW.minusSeconds(60)), NOW, HOUR)).isEqualTo(Transition.NONE);
    }

    @Test
    void reminderAfterIntervalOnly() {
        assertThat(AlertStateMachine.next(true, firing(NOW.minus(Duration.ofMinutes(61))), NOW, HOUR)).isEqualTo(Transition.REPEATED);
        assertThat(AlertStateMachine.next(true, firing(NOW.minus(Duration.ofMinutes(10))), NOW, HOUR)).isEqualTo(Transition.NONE);
    }

    @Test
    void zeroIntervalDisablesReminders() {
        assertThat(AlertStateMachine.next(true, firing(NOW.minus(Duration.ofDays(2))), NOW, Duration.ZERO)).isEqualTo(Transition.NONE);
    }

    @Test
    void recoveryIsAnnouncedOnceThenQuiet() {
        assertThat(AlertStateMachine.next(false, firing(NOW), NOW, HOUR)).isEqualTo(Transition.RECOVERED);
        assertThat(AlertStateMachine.next(false, ok(), NOW, HOUR)).isEqualTo(Transition.NONE);
    }
}
