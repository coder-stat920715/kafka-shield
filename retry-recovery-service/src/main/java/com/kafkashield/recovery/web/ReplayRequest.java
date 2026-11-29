package com.kafkashield.recovery.web;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;

/** limit is only used by the bulk endpoint. */
public record ReplayRequest(@Size(max = 500) String reason, @Min(1) @Max(1000) Integer limit) {
}
