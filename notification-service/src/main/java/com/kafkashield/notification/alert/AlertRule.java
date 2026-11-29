package com.kafkashield.notification.alert;

import java.math.BigDecimal;

public record AlertRule(String ruleId, String description, String metric, String comparison, BigDecimal threshold,
                        int windowSeconds, String severity, boolean enabled) {

    public boolean isBreached(double value) {
        double t = threshold.doubleValue();
        return "GT".equals(comparison) ? value > t : value < t;
    }
}
