package dev.scheduler.it;

import static org.assertj.core.api.Assertions.assertThat;

import dev.scheduler.it.Cluster.Node;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * T8: restart PostgreSQL under load. Services reconnect; every acknowledged job reaches SUCCEEDED;
 * one effect row per effect job. A submission that got no reply is retried with the same key.
 */
class DatabaseRestartIT {

    private static final Logger log = LoggerFactory.getLogger(DatabaseRestartIT.class);

    @Test
    void t8_restartDatabaseUnderLoad() throws Exception {
        try (Cluster cluster = new Cluster("DatabaseRestartIT")) {
            Node api = cluster.startApi();
            cluster.awaitReady(api);
            List<Node> workers = List.of(cluster.startWorker(), cluster.startWorker(), cluster.startWorker());
            workers.forEach(cluster::awaitReady);

            int jobs = 150;
            Set<String> acknowledged = ConcurrentHashMap.newKeySet();
            AtomicInteger retries = new AtomicInteger();
            Thread submitter = Thread.ofPlatform().start(() -> {
                for (int i = 0; i < jobs; i++) {
                    String key = "t8-" + i;
                    // Enough attempts to outlast the restart; 200 ms of work so jobs are in flight.
                    String body = "{\"type\":\"effect\",\"payload\":{\"value\":\"v" + i + "\",\"durationMs\":200},\"maxAttempts\":20}";
                    while (true) {
                        try {
                            HttpResponse<String> r = cluster.submit(api, key, body);
                            if (r.statusCode() == 200 || r.statusCode() == 201) {
                                acknowledged.add(Cluster.extractId(r.body()));
                                break;
                            }
                        } catch (Exception e) {
                            // no reply: retry with the same key
                        }
                        retries.incrementAndGet();
                        try {
                            Thread.sleep(200);
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                }
            });

            Cluster.await(Duration.ofSeconds(60), () -> acknowledged.size() >= 50, "50 jobs acknowledged");
            log.info("T8: restarting PostgreSQL");
            cluster.restartDatabase();
            submitter.join(Duration.ofMinutes(3));
            assertThat(submitter.isAlive()).as("submitter finished").isFalse();
            log.info("T8: {} submissions needed a retry", retries.get());

            assertThat(acknowledged).hasSize(jobs);
            Cluster.await(Duration.ofMinutes(4),
                    () -> cluster.count("SELECT count(*) FROM jobs WHERE state <> 'SUCCEEDED'") == 0,
                    "every acknowledged job SUCCEEDED");
            assertThat(cluster.count("SELECT count(*) FROM jobs")).isEqualTo(jobs);
            assertThat(cluster.count("SELECT count(*) FROM effects")).isEqualTo(jobs);
            assertThat(cluster.count("SELECT count(*) FROM jobs j LEFT JOIN effects e ON e.job_id = j.id WHERE e.job_id IS NULL"))
                    .isZero();
            workers.forEach(w -> assertThat(w.process().isAlive()).as(w.name() + " alive").isTrue());
        }
    }
}
