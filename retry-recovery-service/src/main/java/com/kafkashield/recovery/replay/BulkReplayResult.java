package com.kafkashield.recovery.replay;

import java.util.List;

public record BulkReplayResult(int requested, int replayed, int failed, List<String> failures) {
}
