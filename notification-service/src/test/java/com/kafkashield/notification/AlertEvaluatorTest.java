package com.kafkashield.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.kafkashield.notification.alert.AlertEvaluator;
import com.kafkashield.notification.alert.AlertRepository;
import com.kafkashield.notification.alert.AlertRule;
import com.kafkashield.notification.alert.AlertState;
import com.kafkashield.notification.alert.Transition;
import com.kafkashield.notification.config.NotificationProperties;
import com.kafkashield.notification.metrics.MetricSource;
import com.kafkashield.notification.notify.NotificationDispatcher;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AlertEvaluatorTest {

    private static final Instant NOW = Instant.parse("2026-11-28T10:00:00Z");

    private final AlertRepository repository = mock(AlertRepository.class);
    private final MetricSource metrics = mock(MetricSource.class);
    private final NotificationDispatcher dispatcher = mock(NotificationDispatcher.class);
    private AlertEvaluator evaluator;
    private final AlertRule lagRule = new AlertRule("LAG", "Lag high", "consumer_lag_records", "GT",
        new BigDecimal("1000"), 300, "WARNING", true);

    @BeforeEach
    void setUp() {
        NotificationProperties props = new NotificationProperties("http://x", 15000, 60, "", List.of(), Map.of());
        evaluator = new AlertEvaluator(repository, metrics, dispatcher, props, Clock.fixed(NOW, ZoneOffset.UTC));
        when(repository.state("LAG")).thenReturn(new AlertState("LAG", "OK", null, null, null, null, 0));
        when(dispatcher.dispatch(any())).thenReturn(new NotificationDispatcher.Delivery(true, "log"));
    }

    private Transition run() throws Exception {
        Method m = AlertEvaluator.class.getDeclaredMethod("evaluate", AlertRule.class);
        m.setAccessible(true);
        return (Transition) m.invoke(evaluator, lagRule);
    }

    @Test
    void breachFiresAndPersistsState() throws Exception {
        when(metrics.value("consumer_lag_records")).thenReturn(Optional.of(5000.0));
        assertThat(run()).isEqualTo(Transition.FIRED);
        verify(repository).apply(eq("LAG"), eq(Transition.FIRED), eq(5000.0), eq(NOW), eq("log"));
    }

    @Test
    void valueBelowThresholdDoesNothingWhenOk() throws Exception {
        when(metrics.value("consumer_lag_records")).thenReturn(Optional.of(10.0));
        assertThat(run()).isEqualTo(Transition.NONE);
        verify(dispatcher, never()).dispatch(any());
    }

    @Test
    void missingDataNeverFiresOrClears() throws Exception {
        when(metrics.value("consumer_lag_records")).thenReturn(Optional.empty());
        assertThat(run()).isEqualTo(Transition.NONE);
        verify(repository, never()).apply(anyString(), any(), anyDouble(), any(), anyString());
    }

    @Test
    void undeliveredNotificationDoesNotAdvanceStateSoItIsRetried() throws Exception {
        when(metrics.value("consumer_lag_records")).thenReturn(Optional.of(5000.0));
        when(dispatcher.dispatch(any())).thenReturn(new NotificationDispatcher.Delivery(false, ""));
        assertThat(run()).isEqualTo(Transition.NONE);
        verify(repository, never()).apply(anyString(), any(), anyDouble(), any(), anyString());
    }

    @Test
    void recoveryNotificationIsSentWhenFiringRuleReturnsToNormal() throws Exception {
        when(repository.state("LAG")).thenReturn(new AlertState("LAG", "FIRING", NOW.minusSeconds(900), NOW.minusSeconds(900), 5000.0, null, 1));
        when(metrics.value("consumer_lag_records")).thenReturn(Optional.of(3.0));
        assertThat(run()).isEqualTo(Transition.RECOVERED);
    }
}
