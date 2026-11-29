package com.kafkashield.producer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.kafkashield.producer.domain.IdempotencyConflictException;
import com.kafkashield.producer.domain.IdempotencyRepository;
import com.kafkashield.producer.domain.Payment;
import com.kafkashield.producer.domain.PaymentRepository;
import com.kafkashield.producer.web.dto.PaymentRequest;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;

class PaymentSubmissionServiceTest {

    private final IdempotencyRepository idempotency = mock(IdempotencyRepository.class);
    private final PaymentCommandService commands = mock(PaymentCommandService.class);
    private final PaymentRepository payments = mock(PaymentRepository.class);
    private PaymentSubmissionService service;

    private final PaymentRequest request = new PaymentRequest("ACC-1", "ACC-2", new BigDecimal("25.00"), "USD");
    private final String hash = RequestHasher.hash(request);
    private final UUID paymentId = UUID.randomUUID();
    private final Payment payment = new Payment(paymentId, "ACC-1", "ACC-2", new BigDecimal("25.00"), "USD", "c-1", Instant.now());

    @BeforeEach
    void setUp() {
        service = new PaymentSubmissionService(idempotency, commands, payments);
    }

    @Test
    void newRequestCreatesPayment() {
        when(idempotency.find("client", "key")).thenReturn(Optional.empty());
        when(commands.create(eq("client"), eq("key"), eq(hash), eq(request), anyString())).thenReturn(payment);

        PaymentSubmissionService.Result result = service.submit("client", "key", request, "c-1");

        assertThat(result.replayed()).isFalse();
        assertThat(result.payment()).isSameAs(payment);
    }

    @Test
    void sameKeySameBodyReplaysWithoutCreating() {
        when(idempotency.find("client", "key")).thenReturn(Optional.of(new IdempotencyRepository.Record(hash, paymentId)));
        when(payments.findById(paymentId)).thenReturn(Optional.of(payment));

        PaymentSubmissionService.Result result = service.submit("client", "key", request, "c-1");

        assertThat(result.replayed()).isTrue();
        verify(commands, never()).create(any(), any(), any(), any(), any());
    }

    @Test
    void sameKeyDifferentBodyIsConflict() {
        when(idempotency.find("client", "key")).thenReturn(Optional.of(new IdempotencyRepository.Record("other-hash", paymentId)));

        assertThatThrownBy(() -> service.submit("client", "key", request, "c-1"))
            .isInstanceOf(IdempotencyConflictException.class);
        verify(commands, never()).create(any(), any(), any(), any(), any());
    }

    @Test
    void lostRaceReplaysWinnersPayment() {
        when(idempotency.find("client", "key"))
            .thenReturn(Optional.empty())
            .thenReturn(Optional.of(new IdempotencyRepository.Record(hash, paymentId)));
        when(commands.create(any(), any(), any(), any(), any())).thenThrow(new DuplicateKeyException("dup"));
        when(payments.findById(paymentId)).thenReturn(Optional.of(payment));

        PaymentSubmissionService.Result result = service.submit("client", "key", request, "c-1");

        assertThat(result.replayed()).isTrue();
        assertThat(result.payment()).isSameAs(payment);
    }
}
