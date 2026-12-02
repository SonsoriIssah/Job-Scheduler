package dev.scheduler.job;

import java.time.OffsetDateTime;
import java.util.UUID;

/** One row of job_attempts. {@code outcome} and {@code endedAt} are null while the attempt runs. */
public record JobAttempt(
        UUID jobId,
        int attempt,
        String workerId,
        OffsetDateTime startedAt,
        OffsetDateTime endedAt,
        String outcome,
        String error) {
}
