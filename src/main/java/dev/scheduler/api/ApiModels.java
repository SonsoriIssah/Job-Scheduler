package dev.scheduler.api;

import dev.scheduler.job.Job;
import dev.scheduler.job.JobAttempt;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;

/** Request and response bodies for the /v1/jobs API. */
public final class ApiModels {

    private ApiModels() {
    }

    /** POST /v1/jobs body. runAt and maxAttempts are optional. */
    public record SubmitJobRequest(
            String type,
            Map<String, Object> payload,
            OffsetDateTime runAt,
            Integer maxAttempts) {
    }

    /** Job status. Lease fields are internal and not returned. */
    public record JobResponse(
            UUID id,
            String type,
            String state,
            int attempt,
            int maxAttempts,
            OffsetDateTime runAt,
            String lastError,
            OffsetDateTime createdAt,
            OffsetDateTime updatedAt) {

        static JobResponse from(Job job) {
            return new JobResponse(job.id(), job.type().wireName(), job.state().name(), job.attempt(),
                    job.maxAttempts(), job.runAt(), job.lastError(), job.createdAt(), job.updatedAt());
        }
    }

    public record AttemptResponse(
            int attempt,
            String workerId,
            OffsetDateTime startedAt,
            OffsetDateTime endedAt,
            String outcome,
            String error) {

        static AttemptResponse from(JobAttempt a) {
            return new AttemptResponse(a.attempt(), a.workerId(), a.startedAt(), a.endedAt(), a.outcome(), a.error());
        }
    }
}
