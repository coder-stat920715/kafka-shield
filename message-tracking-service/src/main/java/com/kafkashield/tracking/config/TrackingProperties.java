package com.kafkashield.tracking.config;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "kafkashield.tracking")
public record TrackingProperties(
        String auditTopic,
        String dltTopic,
        long infraBackoffMs,
        int concurrency,
        List<String> monitoredGroups) {
}
