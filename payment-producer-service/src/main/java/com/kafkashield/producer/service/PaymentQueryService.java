package com.kafkashield.producer.service;

import com.kafkashield.producer.domain.Payment;
import com.kafkashield.producer.domain.PaymentNotFoundException;
import com.kafkashield.producer.domain.PaymentRepository;
import com.kafkashield.producer.outbox.OutboxRepository;
import com.kafkashield.producer.web.dto.EventStatusResponse;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentQueryService {

    private final PaymentRepository payments;
    private final OutboxRepository outbox;

    public PaymentQueryService(PaymentRepository payments, OutboxRepository outbox) {
        this.payments = payments;
        this.outbox = outbox;
    }

    @Transactional(readOnly = true)
    public Payment get(UUID paymentId) {
        return payments.findById(paymentId).orElseThrow(() -> new PaymentNotFoundException(paymentId));
    }

    @Transactional(readOnly = true)
    public List<EventStatusResponse> events(UUID paymentId) {
        if (!payments.existsById(paymentId)) {
            throw new PaymentNotFoundException(paymentId);
        }
        return outbox.findByAggregate(paymentId).stream()
                .map(e -> new EventStatusResponse(e.eventId(), e.topic(), e.partitionKey(), e.status(),
                        e.attempts(), e.lastError(), e.createdAt(), e.publishedAt()))
                .toList();
    }
}
