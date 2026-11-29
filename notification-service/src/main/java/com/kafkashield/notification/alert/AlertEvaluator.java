package com.kafkashield.notification.alert;

import com.kafkashield.notification.config.NotificationProperties;
import com.kafkashield.notification.metrics.MetricSource;
import com.kafkashield.notification.notify.Notification;
import com.kafkashield.notification.notify.NotificationDispatcher;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class AlertEvaluator {

    private static final Logger log = LoggerFactory.getLogger(AlertEvaluator.class);

    private final AlertRepository repository;
    private final MetricSource metrics;
    private final NotificationDispatcher dispatcher;
    private final NotificationProperties props;
    private final Clock clock;

    public AlertEvaluator(AlertRepository repository, MetricSource metrics, NotificationDispatcher dispatcher,
                          NotificationProperties props, Clock clock) {
        this.repository = repository;
        this.metrics = metrics;
        this.dispatcher = dispatcher;
        this.props = props;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${kafkashield.notification.evaluation-interval-ms}", initialDelay = 10_000)
    public void evaluateAll() {
        try {
            for (AlertRule rule : repository.rules()) {
                if (rule.enabled()) {
                    evaluate(rule);
                }
            }
        } catch (RuntimeException e) {
            log.warn("Alert evaluation cycle failed: {}", e.toString());
        }
    }

    /** Package-visible for tests. */
    Transition evaluate(AlertRule rule) {
        Optional<Double> value = metrics.value(rule.metric());
        if (value.isEmpty()) {
            log.debug("No data for metric {}; rule {} not evaluated", rule.metric(), rule.ruleId());
            return Transition.NONE;
        }
        Instant now = clock.instant();
        AlertState state = repository.state(rule.ruleId());
        Transition t = AlertStateMachine.next(rule.isBreached(value.get()), state, now,
                Duration.ofMinutes(props.repeatIntervalMinutes()));
        if (t == Transition.NONE) {
            return t;
        }
        NotificationDispatcher.Delivery delivery = dispatcher.dispatch(new Notification(rule.ruleId(),
                rule.description(), rule.severity(), t, value.get(), rule.threshold().doubleValue(), now));
        if (!delivery.delivered()) {
            log.warn("Rule {} transition {} not delivered on any channel; will retry next cycle", rule.ruleId(), t);
            return Transition.NONE;
        }
        repository.apply(rule.ruleId(), t, value.get(), now, delivery.channels());
        return t;
    }
}
