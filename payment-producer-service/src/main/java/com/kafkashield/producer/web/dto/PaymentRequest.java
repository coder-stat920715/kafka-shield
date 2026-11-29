package com.kafkashield.producer.web.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;

public record PaymentRequest(
        @NotBlank @Size(max = 64) String payerAccountId,
        @NotBlank @Size(max = 64) String payeeAccountId,
        @NotNull @Positive @Digits(integer = 15, fraction = 4) BigDecimal amount,
        @NotBlank @Pattern(regexp = "[A-Z]{3}", message = "must be a 3-letter upper-case ISO currency code") String currency) {

    @JsonIgnore
    @AssertTrue(message = "payerAccountId and payeeAccountId must differ")
    public boolean isAccountsDistinct() {
        return payerAccountId == null || payeeAccountId == null || !payerAccountId.equals(payeeAccountId);
    }
}
