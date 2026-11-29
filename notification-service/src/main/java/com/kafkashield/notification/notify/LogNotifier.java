package com.kafkashield.notification.notify;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Always-on channel. Structured logs are picked up by Splunk or any log pipeline. */
@Component
public class LogNotifier implements Notifier {

    private static final Logger log = LoggerFactory.getLogger("kafkashield.alerts");

    @Override
    public String channel() {
        return "log";
    }

    @Override
    public boolean send(Notification n) {
        if (n.transition() == com.kafkashield.notification.alert.Transition.RECOVERED) {
            log.info("ALERT {}", n.text());
        } else {
            log.warn("ALERT {}", n.text());
        }
        return true;
    }
}
