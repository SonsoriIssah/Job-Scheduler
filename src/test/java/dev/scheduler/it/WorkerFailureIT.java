package dev.scheduler.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import dev.scheduler.it.Cluster.AttemptRow;
import dev.scheduler.it.Cluster.JobRow;
import dev.scheduler.it.Cluster.Node;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Acceptance tests T3-T7 with real worker processes. Crash tests repeat {@code it.repeats} times
 * (default 3; CI runs 20 as the PRD requires).
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class WorkerFailureIT {

    private static final Logger log = LoggerFactory.getLogger(WorkerFailureIT.class);
    private static final Duration WAIT = Duration.ofSeconds(60);

    private Cluster cluster;
    private Node api;
    private final List<Node> workers = new ArrayList<>();

    @BeforeAll
    void startCluster() throws Exception {
        cluster = new Cluster("WorkerFailureIT");
        api = cluster.startApi();
        cluster.awaitReady(api); // runs the Flyway migration
        for (int i = 0; i < 2; i++) {
            workers.add(cluster.startWorker());
        }
        workers.forEach(cluster::awaitReady);
    }

    @AfterAll
    void stopCluster() {
        if (cluster != null) {
            cluster.close();
        }
    }

    /** T3: many workers drain a batch with no failures. Every job succeeds on attempt 1; no duplicate claims. */
    @Test
    @Order(1)
    void t3_manyWorkersDrainABatch() throws Exception {
        List<Node> extra = List.of(cluster.startWorker(), cluster.startWorker());
        extra.forEach(cluster::awaitReady);
        int jobs = 300;
        String batch = UUID.randomUUID().toString();
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            List<Future<String>> ids = new ArrayList<>();
            for (int i = 0; i < jobs; i++) {
                String key = batch + "-" + i;
                ids.add(pool.submit(() -> cluster.submitOk(api, key, "{\"type\":\"sleep\",\"payload\":{\"durationMs\":20}}")));
            }
            for (Future<String> id : ids) {
                id.get();
            }
        }

        Cluster.await(WAIT, () -> cluster.count("SELECT count(*) FROM jobs WHERE state <> 'SUCCEEDED'") == 0,
                "all jobs SUCCEEDED");
        assertThat(cluster.count("SELECT count(*) FROM jobs")).isEqualTo(jobs);
        assertThat(cluster.count("SELECT count(*) FROM jobs WHERE attempt <> 1")).isZero();
        assertThat(cluster.count("SELECT count(*) FROM job_attempts")).isEqualTo(jobs);
        assertThat(cluster.count("SELECT count(DISTINCT worker_id) FROM job_attempts")).isGreaterThan(1);

        for (Node n : extra) {
            cluster.kill(n);
        }
    }

    /** T4: kill a worker process mid-job. Another worker reclaims it and it succeeds. */
    @Test
    @Order(2)
    void t4_killedWorkersJobIsRecovered() throws Exception {
        for (int run = 1; run <= Cluster.repeats(); run++) {
            String id = cluster.submitOk(api, UUID.randomUUID().toString(),
                    "{\"type\":\"sleep\",\"payload\":{\"durationMs\":4000},\"maxAttempts\":5}");
            Cluster.await(WAIT, () -> "RUNNING".equals(cluster.job(id).state()), "job RUNNING");
            String owner = cluster.job(id).leaseOwner();

            long killedAt = System.nanoTime();
            killAndReplace(owner);

            Cluster.await(WAIT, () -> cluster.job(id).attempt() >= 2, "job reclaimed");
            log.info("T4 run {}: recovery time (kill to next claim) {} ms", run, (System.nanoTime() - killedAt) / 1_000_000);
            Cluster.await(WAIT, () -> "SUCCEEDED".equals(cluster.job(id).state()), "job SUCCEEDED");

            List<AttemptRow> history = cluster.attempts(id);
            assertThat(history.getFirst().workerId()).isEqualTo(owner);
            assertThat(history.getFirst().outcome()).isEqualTo("LEASE_EXPIRED");
            assertThat(history.getLast().outcome()).isEqualTo("SUCCEEDED");
            assertThat(history.getLast().workerId()).isNotEqualTo(owner);
        }
    }

    /** T5: pause a worker past its lease, resume it after reclaim. Its renewal and completion are rejected; one effect row. */
    @Test
    @Order(3)
    void t5_pausedWorkerIsFencedOff() throws Exception {
        assumeFalse(System.getProperty("os.name").startsWith("Windows"), "SIGSTOP is not available on Windows; CI runs this");
        for (int run = 1; run <= Cluster.repeats(); run++) {
            String id = cluster.submitOk(api, UUID.randomUUID().toString(),
                    "{\"type\":\"effect\",\"payload\":{\"value\":\"t5\",\"durationMs\":3000},\"maxAttempts\":5}");
            Cluster.await(WAIT, () -> "RUNNING".equals(cluster.job(id).state()), "job RUNNING");
            Node paused = cluster.node(cluster.job(id).leaseOwner());
            int staleBefore = countOccurrences(paused.logText(), "stale attempt");

            cluster.pause(paused);
            try {
                Cluster.await(WAIT, () -> cluster.job(id).attempt() >= 2, "another worker reclaimed the job");
            } finally {
                cluster.resume(paused);
            }

            Cluster.await(WAIT, () -> countOccurrences(paused.logText(), "stale attempt") > staleBefore,
                    "paused worker's renewal or completion rejected");
            Cluster.await(WAIT, () -> "SUCCEEDED".equals(cluster.job(id).state()), "job SUCCEEDED");
            assertThat(cluster.count("SELECT count(*) FROM effects WHERE job_id = ?::uuid", id)).isEqualTo(1);
            assertThat(cluster.attempts(id).getFirst().workerId()).isEqualTo(paused.name());
        }
    }

    /** T6: a job that always fails. Delays follow the policy; DEAD at the limit with full history. */
    @Test
    @Order(4)
    void t6_alwaysFailingJobGoesDeadWithBackoff() throws Exception {
        int maxAttempts = 4;
        String id = cluster.submitOk(api, UUID.randomUUID().toString(),
                "{\"type\":\"fail\",\"payload\":{\"failAttempts\":1000},\"maxAttempts\":" + maxAttempts + "}");
        Cluster.await(WAIT, () -> "DEAD".equals(cluster.job(id).state()), "job DEAD");

        JobRow job = cluster.job(id);
        assertThat(job.attempt()).isEqualTo(maxAttempts);
        assertThat(job.lastError()).contains("failing on demand");
        List<AttemptRow> history = cluster.attempts(id);
        assertThat(history).hasSize(maxAttempts);
        assertThat(history).allSatisfy(a -> {
            assertThat(a.outcome()).isEqualTo("FAILED");
            assertThat(a.error()).contains("failing on demand");
        });

        // Gap from the end of attempt n to the start of attempt n+1, both in database time.
        for (int n = 1; n < maxAttempts; n++) {
            long full = Cluster.RETRY_BASE.toMillis() << (n - 1);
            long gap = history.get(n).startedAt().getTime() - history.get(n - 1).endedAt().getTime();
            log.info("T6 delay after attempt {}: {} ms (policy {}-{} ms)", n, gap, full / 2, full);
            assertThat(gap).isGreaterThanOrEqualTo(full / 2)
                    .isLessThanOrEqualTo(full + Cluster.IDLE_POLL.toMillis() + 1500);
        }
    }

    /** T7: crash the worker on every attempt of one job. The job ends DEAD and does not loop forever. */
    @Test
    @Order(5)
    void t7_jobThatCrashesEveryWorkerEndsDead() throws Exception {
        int maxAttempts = 3;
        for (int run = 1; run <= Cluster.repeats(); run++) {
            String id = cluster.submitOk(api, UUID.randomUUID().toString(),
                    "{\"type\":\"sleep\",\"payload\":{\"durationMs\":60000},\"maxAttempts\":" + maxAttempts + "}");
            for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                int expected = attempt;
                Cluster.await(WAIT, () -> {
                    JobRow j = cluster.job(id);
                    return "RUNNING".equals(j.state()) && j.attempt() == expected;
                }, "attempt " + attempt + " RUNNING");
                killAndReplace(cluster.job(id).leaseOwner());
            }
            Cluster.await(WAIT, () -> "DEAD".equals(cluster.job(id).state()), "job DEAD");
            assertThat(cluster.attempts(id)).extracting(AttemptRow::outcome)
                    .containsExactly("LEASE_EXPIRED", "LEASE_EXPIRED", "LEASE_EXPIRED");
        }
    }

    /** Kills the named worker and starts a replacement, keeping two workers alive. */
    private void killAndReplace(String workerName) throws Exception {
        Node victim = cluster.node(workerName);
        assertThat(victim).as("worker %s", workerName).isNotNull();
        cluster.kill(victim);
        workers.remove(victim);
        Node replacement = cluster.startWorker();
        workers.add(replacement);
        // Not waiting for readiness: the surviving worker reaps and reclaims meanwhile.
    }

    private static int countOccurrences(String text, String needle) {
        int count = 0;
        for (int i = text.indexOf(needle); i >= 0; i = text.indexOf(needle, i + 1)) {
            count++;
        }
        return count;
    }
}
