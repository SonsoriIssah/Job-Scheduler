package dev.scheduler.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/** All settings under {@code scheduler.*}. The app refuses to start without an API key. */
@Validated
@ConfigurationProperties("scheduler")
public record SchedulerProperties(
        @NotBlank(message = "set SCHEDULER_API_KEY") String apiKey,
        @Min(1) int defaultMaxAttempts,
        @Min(1) int maxPayloadBytes,
        @Valid @NotNull Worker worker,
        @Valid @NotNull Retry retry) {

    /**
     * @param id                worker ID stored as lease_owner; blank means hostname-pid-random
     * @param maxRunTime        FR11: an attempt running longer than this is stopped and failed
     * @param shutdownGrace     FR12: how long shutdown waits for running handlers
     */
    public record Worker(
            boolean enabled,
            String id,
            @Min(1) int slots,
            @NotNull Duration lease,
            @NotNull Duration heartbeatInterval,
            @NotNull Duration reaperInterval,
            @Min(1) int reaperBatchSize,
            @NotNull Duration idlePollInterval,
            @NotNull Duration maxRunTime,
            @NotNull Duration shutdownGrace) {
    }

    /** FR7 backoff: base doubled per attempt, capped, then jittered to 50-100%. */
    public record Retry(@NotNull Duration base, @NotNull Duration cap) {
    }
}
