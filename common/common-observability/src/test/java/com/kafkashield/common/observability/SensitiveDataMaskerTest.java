package com.kafkashield.common.observability;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class SensitiveDataMaskerTest {

    @Test
    void masksSpacedCardNumber() {
        assertThat(SensitiveDataMasker.maskCardNumbers("card 4111 1111 1111 1111 paid"))
            .isEqualTo("card ****1111 paid");
    }

    @Test
    void masksPlainCardNumber() {
        assertThat(SensitiveDataMasker.maskCardNumbers("pan=4111111111111111;"))
            .isEqualTo("pan=****1111;");
    }

    @Test
    void leavesShortNumbersAlone() {
        assertThat(SensitiveDataMasker.maskCardNumbers("amount 12345 paymentId 987654321"))
            .isEqualTo("amount 12345 paymentId 987654321");
    }

    @Test
    void handlesNullAndEmpty() {
        assertThat(SensitiveDataMasker.maskCardNumbers(null)).isNull();
        assertThat(SensitiveDataMasker.maskCardNumbers("")).isEmpty();
    }
}
