package dev.scheduler.job;

import java.time.OffsetDateTime;
import java.util.Map;

/**
 * A submission before it is stored. {@code runAt} and {@code maxAttempts} may be null,
 * meaning "now" (database time) and the configured default.
 */
public record NewJob(
        String idempotencyKey,
        JobType type,
        Map<String, Object> payload,
        OffsetDateTime runAt,
        Integer maxAttempts) {
}
