package com.kafkashield.producer.service;

import com.kafkashield.producer.web.dto.PaymentRequest;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** Canonical SHA-256 of a payment request, used to detect Idempotency-Key reuse with a different body. */
public final class RequestHasher {

    private RequestHasher() {
    }

    public static String hash(PaymentRequest r) {
        String canonical = r.payerAccountId() + "|" + r.payeeAccountId() + "|"
                + r.amount().stripTrailingZeros().toPlainString() + "|" + r.currency();
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
