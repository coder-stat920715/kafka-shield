package com.kafkashield.producer.service;

import com.kafkashield.producer.domain.IdempotencyConflictException;
import com.kafkashield.producer.domain.IdempotencyRepository;
import com.kafkashield.producer.domain.Payment;
import com.kafkashield.producer.domain.PaymentNotFoundException;
import com.kafkashield.producer.domain.PaymentRepository;
import com.kafkashield.producer.web.dto.PaymentRequest;
import java.util.Optional;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

/**
 * API-level idempotency (separate from Kafka producer idempotence, which only de-duplicates broker retries).
 * Deliberately not transactional: the transaction lives in PaymentCommandService so a lost race can be
 * handled after rollback.
 */
@Service
public class PaymentSubmissionService {

    public record Result(Payment payment, boolean replayed) {
    }

    private final IdempotencyRepository idempotency;
    private final PaymentCommandService commands;
    private final PaymentRepository payments;

    public PaymentSubmissionService(IdempotencyRepository idempotency, PaymentCommandService commands,
                                    PaymentRepository payments) {
        this.idempotency = idempotency;
        this.commands = commands;
        this.payments = payments;
    }

    public Result submit(String clientId, String idempotencyKey, PaymentRequest request, String correlationId) {
        String hash = RequestHasher.hash(request);
        Optional<IdempotencyRepository.Record> existing = idempotency.find(clientId, idempotencyKey);
        if (existing.isPresent()) {
            return replay(existing.get(), idempotencyKey, hash);
        }
        try {
            return new Result(commands.create(clientId, idempotencyKey, hash, request, correlationId), false);
        } catch (DuplicateKeyException race) {
            // A concurrent request with the same key committed first.
            IdempotencyRepository.Record winner = idempotency.find(clientId, idempotencyKey)
                    .orElseThrow(() -> race);
            return replay(winner, idempotencyKey, hash);
        }
    }

    private Result replay(IdempotencyRepository.Record record, String key, String hash) {
        if (!record.requestHash().equals(hash)) {
            throw new IdempotencyConflictException(key);
        }
        Payment payment = payments.findById(record.paymentId())
                .orElseThrow(() -> new PaymentNotFoundException(record.paymentId()));
        return new Result(payment, true);
    }
}
