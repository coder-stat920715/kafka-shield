package com.kafkashield.notification.notify;

public interface Notifier {

    String channel();

    /** @return true when the notification was delivered. */
    boolean send(Notification notification);
}
