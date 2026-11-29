package com.kafkashield.common.exceptions;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ExceptionClassificationTest {

    @Test
    void transientExceptionIsRetryable() {
        Throwable cause = new IllegalStateException("db down");
        TransientProcessingException e = new TransientProcessingException("db unavailable", cause);
        assertThat(e.failureType()).isEqualTo(FailureType.TRANSIENT);
        assertThat(e.code()).isEqualTo("TRANSIENT_FAILURE");
        assertThat(e).hasCause(cause);
    }

    @Test
    void permanentExceptionIsNotRetryable() {
        PermanentProcessingException e = new PermanentProcessingException("INVALID_AMOUNT", "amount must be positive");
        assertThat(e.failureType()).isEqualTo(FailureType.PERMANENT);
        assertThat(e.code()).isEqualTo("INVALID_AMOUNT");
        assertThat(e.getCause()).isNull();
    }
}
