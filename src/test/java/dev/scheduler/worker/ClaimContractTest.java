package dev.scheduler.worker;

import static org.assertj.core.api.Assertions.assertThat;

import dev.scheduler.IntegrationTest;
import dev.scheduler.job.Job;
import dev.scheduler.job.JobService;
import dev.scheduler.job.JobState;
import dev.scheduler.job.JobType;
import dev.scheduler.job.NewJob;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Database-level contract for the claim and completion paths (FR3, FR6).
 */
class ClaimContractTest extends IntegrationTest {

    private static final Duration LEASE = Duration.ofSeconds(30);

    @Autowired
    JobService jobService;
    @Autowired
    JobClaimer claimer;
    @Autowired
    LeaseRepository leases;

    @Test
    void claimMovesJobToRunningWithAttemptOneAndHistoryRow() {
        UUID id = submitSleep(null);
        List<Job> claimed = claimer.claim("w1", 10, LEASE);

        assertThat(claimed).singleElement().satisfies(job -> {
            assertThat(job.id()).isEqualTo(id);
            assertThat(job.state()).isEqualTo(JobState.RUNNING);
            assertThat(job.attempt()).isEqualTo(1);
            assertThat(job.leaseOwner()).isEqualTo("w1");
            assertThat(job.leaseExpiresAt()).isNotNull();
        });
        assertThat(jobService.attempts(id)).singleElement()
                .satisfies(a -> assertThat(a.workerId()).isEqualTo("w1"));
    }

    @Test
    void claimTakesNoMoreThanFreeSlots() {
        for (int i = 0; i < 5; i++) {
            submitSleep(null);
        }
        assertThat(claimer.claim("w1", 2, LEASE)).hasSize(2);
        assertThat(claimer.claim("w1", 10, LEASE)).hasSize(3);
        assertThat(claimer.claim("w1", 10, LEASE)).isEmpty();
    }

    @Test
    void futureJobsAreNotClaimed() {
        submitSleep(OffsetDateTime.now().plusDays(1));
        assertThat(claimer.claim("w1", 10, LEASE)).isEmpty();
    }

    /** T3 at the database level: many workers drain a batch; nobody gets the same attempt twice. */
    @RepeatedTest(20)
    void concurrentWorkersNeverClaimTheSameJob() throws Exception {
        int jobCount = 200;
        int workers = 8;
        for (int i = 0; i < jobCount; i++) {
            submitSleep(null);
        }

        List<Job> allClaimed = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(workers)) {
            for (int w = 0; w < workers; w++) {
                String workerId = "w" + w;
                pool.submit(() -> {
                    start.await();
                    List<Job> batch;
                    while (!(batch = claimer.claim(workerId, 5, LEASE)).isEmpty()) {
                        allClaimed.addAll(batch);
                    }
                    return null;
                });
            }
            start.countDown();
        }

        assertThat(allClaimed).hasSize(jobCount);
        assertThat(allClaimed.stream().map(Job::id).distinct()).hasSize(jobCount);
        assertThat(allClaimed).allSatisfy(j -> assertThat(j.attempt()).isEqualTo(1));
    }

    @Test
    void completeMarksSucceeded() {
        UUID id = submitSleep(null);
        Job job = claimer.claim("w1", 1, LEASE).getFirst();

        assertThat(leases.complete(id, job.attempt())).isTrue();
        assertThat(jobService.get(id).state()).isEqualTo(JobState.SUCCEEDED);
        assertThat(jobService.attempts(id).getFirst().outcome()).isEqualTo("SUCCEEDED");
    }

    @Test
    void effectIsRecordedOnceWithCompletion() {
        UUID id = jobService.submit(new NewJob("effect-1", JobType.EFFECT, Map.of("value", "v"), null, null))
                .job().id();
        Job job = claimer.claim("w1", 1, LEASE).getFirst();

        assertThat(leases.completeWithEffect(id, job.attempt(), "v")).isTrue();
        assertThat(leases.completeWithEffect(id, job.attempt(), "v")).isFalse(); // already SUCCEEDED
        assertThat(effectCount(id)).isEqualTo(1);
    }

    private UUID submitSleep(OffsetDateTime runAt) {
        return jobService.submit(new NewJob(UUID.randomUUID().toString(), JobType.SLEEP,
                Map.of("durationMs", 1), runAt, null)).job().id();
    }

    private long effectCount(UUID jobId) {
        return jdbc.sql("SELECT count(*) FROM effects WHERE job_id = :id").param("id", jobId)
                .query(Long.class).single();
    }
}
