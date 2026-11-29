package com.kafkashield.producer.web.dto;

import com.kafkashield.producer.domain.Payment;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PaymentResponse(
        UUID paymentId,
        String payerAccountId,
        String payeeAccountId,
        BigDecimal amount,
        String currency,
        String status,
        String correlationId,
        Instant createdAt) {

    public static PaymentResponse from(Payment p) {
        return new PaymentResponse(p.getPaymentId(), p.getPayerAccountId(), p.getPayeeAccountId(),
                p.getAmount(), p.getCurrency(), p.getStatus(), p.getCorrelationId(), p.getCreatedAt());
    }
}
