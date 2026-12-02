package dev.scheduler.worker;

import dev.scheduler.job.Job;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.function.Supplier;
import org.springframework.stereotype.Component;

/**
 * FR10 metrics, readable at /actuator/metrics (API key required). Percentiles for claim latency
 * and queue delay are switched on in application.properties.
 */
@Component
public class WorkerMetrics {

    private final Timer claimLatency;
    private final Timer queueDelay;
    private final Counter claimed;
    private final Counter succeeded;
    private final Counter failed;
    private final Counter stale;
    private final Counter reaped;

    public WorkerMetrics(MeterRegistry registry) {
        claimLatency = Timer.builder("scheduler.claim.latency").description("Claim transaction time").register(registry);
        queueDelay = Timer.builder("scheduler.queue.delay").description("Due time to claim").register(registry);
        claimed = registry.counter("scheduler.attempts.claimed");
        succeeded = registry.counter("scheduler.attempts", "outcome", "succeeded");
        failed = registry.counter("scheduler.attempts", "outcome", "failed");
        stale = registry.counter("scheduler.attempts", "outcome", "stale");
        reaped = registry.counter("scheduler.leases.reaped");
    }

    <T> T timeClaim(Supplier<T> claim) {
        return claimLatency.record(claim);
    }

    /** Queue delay uses the database's own times: run_at and the claim's updated_at. */
    void claimed(Job job) {
        claimed.increment();
        Duration delay = Duration.between(job.runAt(), job.updatedAt());
        queueDelay.record(delay.isNegative() ? Duration.ZERO : delay);
    }

    void succeeded() {
        succeeded.increment();
    }

    void failed() {
        failed.increment();
    }

    void stale() {
        stale.increment();
    }

    void reaped(int count) {
        reaped.increment(count);
    }
}
