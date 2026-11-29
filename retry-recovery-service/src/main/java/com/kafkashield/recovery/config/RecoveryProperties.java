package com.kafkashield.recovery.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "kafkashield.recovery")
public record RecoveryProperties(
        String dltTopic,
        String replayTopic,
        String auditTopic,
        long publishTimeoutMs,
        long infraBackoffMs,
        int maxReplaysPerEvent,
        int staleReplayPendingMinutes,
        int bulkReplayMax) {
}
