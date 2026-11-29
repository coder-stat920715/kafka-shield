package com.kafkashield.notification.notify;

import java.util.ArrayList;
import java.util.List;
import org.springframework.stereotype.Component;

@Component
public class NotificationDispatcher {

    public record Delivery(boolean delivered, String channels) {
    }

    private final List<Notifier> notifiers;

    public NotificationDispatcher(List<Notifier> notifiers) {
        this.notifiers = List.copyOf(notifiers);
    }

    /** Delivered if at least one channel accepted it. Otherwise the evaluator retries on its next cycle. */
    public Delivery dispatch(Notification n) {
        List<String> ok = new ArrayList<>();
        for (Notifier notifier : notifiers) {
            if (notifier instanceof WebhookNotifier w && !w.enabled()) {
                continue;
            }
            if (notifier.send(n)) {
                ok.add(notifier.channel());
            }
        }
        return new Delivery(!ok.isEmpty(), String.join(",", ok));
    }
}
