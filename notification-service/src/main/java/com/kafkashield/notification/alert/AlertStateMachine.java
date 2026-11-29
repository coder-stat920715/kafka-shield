package com.kafkashield.notification.alert;

import java.time.Duration;
import java.time.Instant;

/**
 * Deduplication: one FIRED notification per incident, optional reminders, one RECOVERED notification.
 * A continuously breaching metric produces NONE on every evaluation in between.
 */
public final class AlertStateMachine {

    private AlertStateMachine() {
    }

    public static Transition next(boolean breached, AlertState state, Instant now, Duration repeatInterval) {
        if (breached) {
            if (!state.isFiring()) {
                return Transition.FIRED;
            }
            boolean remind = repeatInterval != null && !repeatInterval.isZero() && !repeatInterval.isNegative()
                    && state.lastNotifiedAt() != null && !now.isBefore(state.lastNotifiedAt().plus(repeatInterval));
            return remind ? Transition.REPEATED : Transition.NONE;
        }
        return state.isFiring() ? Transition.RECOVERED : Transition.NONE;
    }
}
