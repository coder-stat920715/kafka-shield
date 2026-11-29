package com.kafkashield.producer.config;

import java.util.UUID;

/** Selects the Kafka record key. ACCOUNT keeps all payments of one payer on one partition (ordering). */
public enum PartitionKeyStrategy {
    ACCOUNT,
    PAYMENT;

    public String keyFor(UUID paymentId, String payerAccountId) {
        return this == ACCOUNT ? payerAccountId : paymentId.toString();
    }
}
