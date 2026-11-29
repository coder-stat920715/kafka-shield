package com.kafkashield.producer.web;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.kafkashield.producer.bulk.BulkService;
import com.kafkashield.producer.domain.IdempotencyConflictException;
import com.kafkashield.producer.domain.Payment;
import com.kafkashield.producer.domain.PaymentNotFoundException;
import com.kafkashield.producer.service.PaymentQueryService;
import com.kafkashield.producer.service.PaymentSubmissionService;
import com.kafkashield.producer.service.ProducerMetricsService;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(PaymentController.class)
class PaymentControllerTest {

    private static final String VALID = "{\"payerAccountId\":\"ACC-1\",\"payeeAccountId\":\"ACC-2\","
        + "\"amount\":25.00,\"currency\":\"USD\"}";

    @Autowired
    MockMvc mvc;

    @MockitoBean
    PaymentSubmissionService submission;
    @MockitoBean
    PaymentQueryService queries;
    @MockitoBean
    BulkService bulk;
    @MockitoBean
    ProducerMetricsService metrics;

    private static Payment payment() {
        return new Payment(UUID.randomUUID(), "ACC-1", "ACC-2", new BigDecimal("25.00"), "USD", "c-1", Instant.now());
    }

    @Test
    void validRequestIsAccepted() throws Exception {
        when(submission.submit(anyString(), anyString(), any(), any()))
            .thenReturn(new PaymentSubmissionService.Result(payment(), false));

        mvc.perform(post("/api/v1/payments").header("X-Client-Id", "c").header("Idempotency-Key", "k-1")
                .contentType(MediaType.APPLICATION_JSON).content(VALID))
            .andExpect(status().isAccepted())
            .andExpect(header().exists("X-Correlation-Id"))
            .andExpect(jsonPath("$.status").value("ACCEPTED"));
    }

    @Test
    void replayReturns200WithHeader() throws Exception {
        when(submission.submit(anyString(), anyString(), any(), any()))
            .thenReturn(new PaymentSubmissionService.Result(payment(), true));

        mvc.perform(post("/api/v1/payments").header("X-Client-Id", "c").header("Idempotency-Key", "k-1")
                .contentType(MediaType.APPLICATION_JSON).content(VALID))
            .andExpect(status().isOk())
            .andExpect(header().string("Idempotent-Replayed", "true"));
    }

    @Test
    void invalidBodyReturnsValidationErrorWithViolations() throws Exception {
        String bad = "{\"payerAccountId\":\"ACC-1\",\"payeeAccountId\":\"ACC-1\",\"amount\":-5,\"currency\":\"usd\"}";
        mvc.perform(post("/api/v1/payments").header("X-Client-Id", "c").header("Idempotency-Key", "k-1")
                .contentType(MediaType.APPLICATION_JSON).content(bad))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"))
            .andExpect(jsonPath("$.violations").isNotEmpty());
    }

    @Test
    void missingIdempotencyKeyIsBadRequest() throws Exception {
        mvc.perform(post("/api/v1/payments").header("X-Client-Id", "c")
                .contentType(MediaType.APPLICATION_JSON).content(VALID))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.code").value("BAD_REQUEST"));
    }

    @Test
    void reusedKeyWithDifferentBodyIsConflict() throws Exception {
        when(submission.submit(anyString(), anyString(), any(), any())).thenThrow(new IdempotencyConflictException("k-1"));
        mvc.perform(post("/api/v1/payments").header("X-Client-Id", "c").header("Idempotency-Key", "k-1")
                .contentType(MediaType.APPLICATION_JSON).content(VALID))
            .andExpect(status().isConflict())
            .andExpect(jsonPath("$.code").value("IDEMPOTENCY_KEY_REUSED"));
    }

    @Test
    void unknownPaymentIsNotFound() throws Exception {
        UUID id = UUID.randomUUID();
        when(queries.get(id)).thenThrow(new PaymentNotFoundException(id));
        mvc.perform(get("/api/v1/payments/" + id)).andExpect(status().isNotFound())
            .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }
}
