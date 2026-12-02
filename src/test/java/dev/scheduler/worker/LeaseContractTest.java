package dev.scheduler.worker;

import static org.assertj.core.api.Assertions.assertThat;

import dev.scheduler.IntegrationTest;
import dev.scheduler.job.Job;
import dev.scheduler.job.JobAttempt;
import dev.scheduler.job.JobService;
import dev.scheduler.job.JobState;
import dev.scheduler.job.JobType;
import dev.scheduler.job.NewJob;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Contract for M3 (FR4-FR7): leases, fencing, retries and the reaper, at the database level.
 * The process-level T4, T5 and T7 tests (killing or pausing a real worker) come after WorkerLoop exists.
 */
class LeaseContractTest extends IntegrationTest {

    private static final Duration LONG_LEASE = Duration.ofSeconds(30);
    private static final Duration TINY_LEASE = Duration.ofMillis(1);

    @Autowired
    JobService jobService;
    @Autowired
    JobClaimer claimer;
    @Autowired
    LeaseRepository leases;
    @Autowired
    Reaper reaper;

    @Test
    void currentAttemptCanRenew() {
        UUID id = submit(JobType.SLEEP, Map.of("durationMs", 1), 5);
        Job job = claimer.claim("w1", 1, LONG_LEASE).getFirst();

        assertThat(leases.renew(id, job.attempt(), LONG_LEASE)).isTrue();
        assertThat(jobService.get(id).leaseExpiresAt()).isAfterOrEqualTo(job.leaseExpiresAt());
    }

    /** T5 at the database level: a stale attempt cannot renew, complete or write an effect. */
    @Test
    void staleAttemptIsFencedOff() throws Exception {
        UUID id = submit(JobType.EFFECT, Map.of("value", "v"), 5);
        Job stale = claimer.claim("w1", 1, TINY_LEASE).getFirst();
        Thread.sleep(20); // let the 1 ms lease expire

        assertThat(reaper.reapExpired(10)).isEqualTo(1);
        jdbc.sql("UPDATE jobs SET run_at = now() WHERE id = :id").param("id", id).update(); // skip retry delay
        Job current = claimer.claim("w2", 1, LONG_LEASE).getFirst();
        assertThat(current.attempt()).isEqualTo(stale.attempt() + 1);

        assertThat(leases.renew(id, stale.attempt(), LONG_LEASE)).isFalse();
        assertThat(leases.complete(id, stale.attempt())).isFalse();
        assertThat(leases.completeWithEffect(id, stale.attempt(), "v")).isFalse();
        assertThat(effectCount(id)).isZero();

        assertThat(leases.completeWithEffect(id, current.attempt(), "v")).isTrue();
        assertThat(effectCount(id)).isEqualTo(1);
    }

    /** T6 at the database level: failures retry, then the job is DEAD with full history. */
    @Test
    void failureRetriesThenGoesDead() {
        UUID id = submit(JobType.FAIL, Map.of("failAttempts", 1000), 2);

        Job first = claimer.claim("w1", 1, LONG_LEASE).getFirst();
        assertThat(leases.fail(id, first.attempt(), "boom 1", Duration.ZERO)).isTrue();
        assertThat(jobService.get(id).state()).isEqualTo(JobState.QUEUED);

        Job second = claimer.claim("w1", 1, LONG_LEASE).getFirst();
        assertThat(leases.fail(id, second.attempt(), "boom 2", Duration.ZERO)).isTrue();

        Job dead = jobService.get(id);
        assertThat(dead.state()).isEqualTo(JobState.DEAD);
        assertThat(dead.lastError()).isEqualTo("boom 2");
        List<JobAttempt> history = jobService.attempts(id);
        assertThat(history).extracting(JobAttempt::outcome).containsExactly("FAILED", "FAILED");
        assertThat(claimer.claim("w1", 1, LONG_LEASE)).isEmpty();
    }

    @Test
    void retryDelayPushesRunAtIntoTheFuture() {
        UUID id = submit(JobType.FAIL, Map.of("failAttempts", 1), 3);
        Job job = claimer.claim("w1", 1, LONG_LEASE).getFirst();
        leases.fail(id, job.attempt(), "boom", Duration.ofMinutes(1));

        assertThat(claimer.claim("w1", 1, LONG_LEASE)).isEmpty();
    }

    /** T7 at the database level: a lease that expires on the last attempt ends DEAD, not in a loop. */
    @Test
    void expiredLeaseOnLastAttemptGoesDead() throws Exception {
        UUID id = submit(JobType.SLEEP, Map.of("durationMs", 1), 1);
        claimer.claim("w1", 1, TINY_LEASE);
        Thread.sleep(20);

        assertThat(reaper.reapExpired(10)).isEqualTo(1);
        assertThat(jobService.get(id).state()).isEqualTo(JobState.DEAD);
        assertThat(jobService.attempts(id)).extracting(JobAttempt::outcome).containsExactly("LEASE_EXPIRED");
    }

    @Test
    void reaperIgnoresLiveLeases() {
        submit(JobType.SLEEP, Map.of("durationMs", 1), 5);
        claimer.claim("w1", 1, LONG_LEASE);
        assertThat(reaper.reapExpired(10)).isZero();
    }

    private UUID submit(JobType type, Map<String, Object> payload, int maxAttempts) {
        return jobService.submit(new NewJob(UUID.randomUUID().toString(), type, payload, null, maxAttempts))
                .job().id();
    }

    private long effectCount(UUID jobId) {
        return jdbc.sql("SELECT count(*) FROM effects WHERE job_id = :id").param("id", jobId)
                .query(Long.class).single();
    }
}
