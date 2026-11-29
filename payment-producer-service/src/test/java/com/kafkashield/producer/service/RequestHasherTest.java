package com.kafkashield.producer.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.kafkashield.producer.web.dto.PaymentRequest;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;

class RequestHasherTest {

    private static PaymentRequest req(String amount, String currency) {
        return new PaymentRequest("ACC-1", "ACC-2", new BigDecimal(amount), currency);
    }

    @Test
    void sameRequestSameHash() {
        assertThat(RequestHasher.hash(req("10.00", "USD"))).isEqualTo(RequestHasher.hash(req("10.00", "USD")));
    }

    @Test
    void numericallyEqualAmountsHashEqually() {
        assertThat(RequestHasher.hash(req("10.00", "USD"))).isEqualTo(RequestHasher.hash(req("10", "USD")));
    }

    @Test
    void anyFieldChangeChangesHash() {
        assertThat(RequestHasher.hash(req("10.00", "USD"))).isNotEqualTo(RequestHasher.hash(req("10.01", "USD")));
        assertThat(RequestHasher.hash(req("10.00", "USD"))).isNotEqualTo(RequestHasher.hash(req("10.00", "EUR")));
    }

    @Test
    void hashIs64HexCharacters() {
        assertThat(RequestHasher.hash(req("1", "USD"))).hasSize(64).matches("[0-9a-f]+");
    }
}
