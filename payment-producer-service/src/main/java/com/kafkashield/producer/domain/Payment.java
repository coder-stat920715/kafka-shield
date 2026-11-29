package com.kafkashield.producer.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payment")
public class Payment {

    @Id
    @Column(name = "payment_id")
    private UUID paymentId;

    @Column(name = "payer_account_id", nullable = false)
    private String payerAccountId;

    @Column(name = "payee_account_id", nullable = false)
    private String payeeAccountId;

    @Column(name = "amount", nullable = false)
    private BigDecimal amount;

    @Column(name = "currency", nullable = false, length = 3)
    private String currency;

    @Column(name = "status", nullable = false)
    private String status;

    @Column(name = "correlation_id", nullable = false)
    private String correlationId;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Version
    @Column(name = "version")
    private Long version;

    protected Payment() {
    }

    public Payment(UUID paymentId, String payerAccountId, String payeeAccountId, BigDecimal amount,
                   String currency, String correlationId, Instant now) {
        this.paymentId = paymentId;
        this.payerAccountId = payerAccountId;
        this.payeeAccountId = payeeAccountId;
        this.amount = amount;
        this.currency = currency;
        this.status = "ACCEPTED";
        this.correlationId = correlationId;
        this.createdAt = now;
        this.updatedAt = now;
    }

    public UUID getPaymentId() { return paymentId; }
    public String getPayerAccountId() { return payerAccountId; }
    public String getPayeeAccountId() { return payeeAccountId; }
    public BigDecimal getAmount() { return amount; }
    public String getCurrency() { return currency; }
    public String getStatus() { return status; }
    public String getCorrelationId() { return correlationId; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
