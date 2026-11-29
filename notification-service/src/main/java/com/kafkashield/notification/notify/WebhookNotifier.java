package com.kafkashield.notification.notify;

import com.kafkashield.notification.config.NotificationProperties;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/** Slack-compatible JSON webhook ({"text": ...}). Disabled when no URL is configured. */
@Component
public class WebhookNotifier implements Notifier {

    private static final Logger log = LoggerFactory.getLogger(WebhookNotifier.class);

    private final String url;
    private final RestClient client = RestClient.create();

    public WebhookNotifier(NotificationProperties props) {
        this.url = props.webhookUrl();
    }

    @Override
    public String channel() {
        return "webhook";
    }

    public boolean enabled() {
        return url != null && !url.isBlank();
    }

    @Override
    public boolean send(Notification n) {
        if (!enabled()) {
            return true;
        }
        try {
            client.post().uri(url).body(Map.of("text", n.text())).retrieve().toBodilessEntity();
            return true;
        } catch (RuntimeException e) {
            log.warn("Webhook delivery failed: {}", e.toString());
            return false;
        }
    }
}
