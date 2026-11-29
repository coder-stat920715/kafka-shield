package com.kafkashield.notification.web;

import com.kafkashield.notification.alert.AlertRepository;
import com.kafkashield.notification.alert.AlertRule;
import com.kafkashield.notification.alert.AlertState;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/alerts")
public class AlertController {

    public record RuleUpdate(@DecimalMin("0") BigDecimal threshold, Boolean enabled, @Min(1) Integer windowSeconds) {
    }

    private final AlertRepository repository;

    public AlertController(AlertRepository repository) {
        this.repository = repository;
    }

    @GetMapping("/rules")
    public List<AlertRule> rules() {
        return repository.rules();
    }

    @PutMapping("/rules/{ruleId}")
    public AlertRule update(@PathVariable String ruleId, @Valid @RequestBody RuleUpdate update) {
        return repository.updateRule(ruleId, update.threshold(), update.enabled(), update.windowSeconds())
                .orElseThrow(() -> new IllegalArgumentException("Unknown rule " + ruleId));
    }

    @GetMapping("/active")
    public List<AlertState> active() {
        return repository.activeStates();
    }

    @GetMapping("/history")
    public List<Map<String, Object>> history(@RequestParam(defaultValue = "100") int limit) {
        return repository.history(Math.max(1, Math.min(limit, 500)));
    }
}
