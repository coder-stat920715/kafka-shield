package com.kafkashield.tracking.web;

import java.util.UUID;

public class MessageNotFoundException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public MessageNotFoundException(UUID eventId) {
        super("Message " + eventId + " not found");
    }
}
