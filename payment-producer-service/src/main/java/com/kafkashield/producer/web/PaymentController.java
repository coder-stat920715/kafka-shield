package com.kafkashield.producer.web;

import com.kafkashield.common.observability.MdcKeys;
import com.kafkashield.producer.bulk.BulkService;
import com.kafkashield.producer.service.PaymentQueryService;
import com.kafkashield.producer.service.PaymentSubmissionService;
import com.kafkashield.producer.service.ProducerMetricsService;
import com.kafkashield.producer.web.dto.BulkJobResponse;
import com.kafkashield.producer.web.dto.BulkPaymentRequest;
import com.kafkashield.producer.web.dto.EventStatusResponse;
import com.kafkashield.producer.web.dto.PaymentRequest;
import com.kafkashield.producer.web.dto.PaymentResponse;
import com.kafkashield.producer.web.dto.ProducerMetricsResponse;
import jakarta.validation.Valid;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * X-Client-Id identifies the caller for idempotency scoping. Phase 13 replaces it with the authenticated JWT subject.
 */
@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

    private final PaymentSubmissionService submission;
    private final PaymentQueryService queries;
    private final BulkService bulk;
    private final ProducerMetricsService metrics;

    public PaymentController(PaymentSubmissionService submission, PaymentQueryService queries,
                             BulkService bulk, ProducerMetricsService metrics) {
        this.submission = submission;
        this.queries = queries;
        this.bulk = bulk;
        this.metrics = metrics;
    }

    @PostMapping
    public ResponseEntity<PaymentResponse> submit(
            @RequestHeader("X-Client-Id") String clientId,
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @Valid @RequestBody PaymentRequest request) {
        if (clientId.isBlank() || clientId.length() > 64) {
            throw new IllegalArgumentException("X-Client-Id must be 1 to 64 characters");
        }
        if (idempotencyKey.isBlank() || idempotencyKey.length() > 128) {
            throw new IllegalArgumentException("Idempotency-Key must be 1 to 128 characters");
        }
        PaymentSubmissionService.Result result =
                submission.submit(clientId, idempotencyKey, request, MDC.get(MdcKeys.CORRELATION_ID));
        PaymentResponse body = PaymentResponse.from(result.payment());
        if (result.replayed()) {
            return ResponseEntity.ok().header("Idempotent-Replayed", "true").body(body);
        }
        return ResponseEntity.accepted().body(body);
    }

    @PostMapping("/bulk")
    public ResponseEntity<Map<String, Object>> bulk(@Valid @RequestBody BulkPaymentRequest request) {
        UUID jobId = bulk.start(request);
        return ResponseEntity.accepted().body(Map.of("jobId", jobId, "status", "RUNNING"));
    }

    @GetMapping("/bulk/{jobId}")
    public BulkJobResponse bulkStatus(@PathVariable UUID jobId) {
        return bulk.get(jobId);
    }

    @GetMapping("/producer/metrics")
    public ProducerMetricsResponse producerMetrics() {
        return metrics.snapshot();
    }

    @GetMapping("/{paymentId}")
    public PaymentResponse get(@PathVariable UUID paymentId) {
        return PaymentResponse.from(queries.get(paymentId));
    }

    @GetMapping("/{paymentId}/events")
    public List<EventStatusResponse> events(@PathVariable UUID paymentId) {
        return queries.events(paymentId);
    }
}
