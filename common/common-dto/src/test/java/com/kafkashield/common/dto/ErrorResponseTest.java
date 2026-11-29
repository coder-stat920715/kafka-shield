package com.kafkashield.common.dto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class ErrorResponseTest {

    @Test
    void violationsAreDefensivelyCopied() {
        List<FieldViolation> source = new ArrayList<>();
        source.add(new FieldViolation("amount", "must be positive"));
        ErrorResponse r = new ErrorResponse(Instant.now(), 400, "VALIDATION_FAILED", "bad", "/p", "c-1", source);
        source.clear();
        assertThat(r.violations()).hasSize(1);
        assertThatThrownBy(() -> r.violations().add(new FieldViolation("x", "y")))
            .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void factoryCreatesEmptyViolations() {
        ErrorResponse r = ErrorResponse.of(404, "NOT_FOUND", "missing", "/p", null);
        assertThat(r.violations()).isEmpty();
        assertThat(r.timestamp()).isNotNull();
    }

    @Test
    void codeIsRequired() {
        assertThatThrownBy(() -> new ErrorResponse(Instant.now(), 500, null, "m", "/p", null, null))
            .isInstanceOf(NullPointerException.class);
    }
}
