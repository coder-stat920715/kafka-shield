package com.kafkashield.producer.domain;

import java.util.UUID;

public class PaymentNotFoundException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public PaymentNotFoundException(UUID paymentId) {
        super("Payment " + paymentId + " not found");
    }
}
