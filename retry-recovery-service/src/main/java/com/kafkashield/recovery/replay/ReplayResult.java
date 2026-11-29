package com.kafkashield.recovery.replay;

import java.util.UUID;

public record ReplayResult(UUID replayId, UUID eventId, UUID dltRecordId, int replayAttempt, String status) {
}
