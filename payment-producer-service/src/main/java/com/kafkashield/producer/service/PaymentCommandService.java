package com.kafkashield.producer.service;

import com.kafkashield.producer.config.ProducerProperties;
import com.kafkashield.producer.domain.IdempotencyRepository;
import com.kafkashield.producer.domain.Payment;
import com.kafkashield.producer.domain.PaymentRepository;
import com.kafkashield.producer.outbox.OutboxRepository;
import com.kafkashield.producer.outbox.PaymentEventFactory;
import com.kafkashield.producer.web.dto.PaymentRequest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Writes payment, outbox row and idempotency record in ONE database transaction. */
@Service
public class PaymentCommandService {

    private final PaymentRepository payments;
    private final OutboxRepository outbox;
    private final IdempotencyRepository idempotency;
    private final PaymentEventFactory eventFactory;
    private final ProducerProperties properties;
    private final Clock clock;

    public PaymentCommandService(PaymentRepository payments, OutboxRepository outbox,
                                 IdempotencyRepository idempotency, PaymentEventFactory eventFactory,
                                 ProducerProperties properties, Clock clock) {
        this.payments = payments;
        this.outbox = outbox;
        this.idempotency = idempotency;
        this.eventFactory = eventFactory;
        this.properties = properties;
        this.clock = clock;
    }

    @Transactional
    public Payment create(String clientId, String idempotencyKey, String requestHash,
                          PaymentRequest request, String correlationId) {
        UUID paymentId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        Instant now = clock.instant();

        // Idempotency insert goes first: a duplicate key aborts the transaction before anything else is written.
        idempotency.insert(clientId, idempotencyKey, requestHash, paymentId,
                now.plus(Duration.ofHours(properties.idempotencyTtlHours())));

        Payment payment = new Payment(paymentId, request.payerAccountId(), request.payeeAccountId(),
                request.amount(), request.currency(), correlationId, now);
        payments.save(payment);

        outbox.insert(eventFactory.create(eventId, paymentId, request.payerAccountId(), request.payeeAccountId(),
                request.amount(), request.currency(), now, correlationId));
        return payment;
    }
}
