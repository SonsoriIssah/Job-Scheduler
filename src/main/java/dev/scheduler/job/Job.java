package dev.scheduler.job;

import java.time.OffsetDateTime;
import java.util.UUID;

/** One row of the jobs table. The payload stays as raw JSON text. */
public record Job(
        UUID id,
        String idempotencyKey,
        String requestHash,
        JobType type,
        String payloadJson,
        JobState state,
        int attempt,
        int maxAttempts,
        OffsetDateTime runAt,
        String leaseOwner,
        OffsetDateTime leaseExpiresAt,
        String lastError,
        OffsetDateTime createdAt,
        OffsetDateTime updatedAt) {
}
