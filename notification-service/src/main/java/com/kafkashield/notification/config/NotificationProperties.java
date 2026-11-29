package com.kafkashield.notification.config;

import java.util.List;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "kafkashield.notification")
public record NotificationProperties(
        String prometheusUrl,
        long evaluationIntervalMs,
        long repeatIntervalMinutes,
        String webhookUrl,
        List<String> kafkaTopics,
        Map<String, String> metricQueries) {
}
