package com.kafkashield.producer.web.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

/** Test workload generator. Typical counts: 10000, 100000, 500000, 1000000. */
public record BulkPaymentRequest(
        @Min(1) int count,
        @Min(2) @Max(1000000) Integer accountPoolSize) {

    public int effectiveAccountPoolSize() {
        return accountPoolSize == null ? 1000 : accountPoolSize;
    }
}
