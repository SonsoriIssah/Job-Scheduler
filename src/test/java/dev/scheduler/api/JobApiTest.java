package dev.scheduler.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.scheduler.IntegrationTest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.RepetitionInfo;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** M1 acceptance: FR1, FR2, FR8, T1, T2, plus API key and validation. Uses real HTTP. */
class JobApiTest extends IntegrationTest {

    private static final String EFFECT = """
            {"type":"effect","payload":{"value":"hello"}}""";

    private final HttpClient http = HttpClient.newHttpClient();

    @Value("${local.server.port}")
    int port;

    @Autowired
    JsonMapper json;

    // ---- FR1 / FR8 ----

    @Test
    void submitCreatesQueuedJobAndStatusIsReadable() throws Exception {
        var created = post("key-1", EFFECT);
        assertThat(created.statusCode()).isEqualTo(201);
        assertThat(created.headers().firstValue("Location")).isPresent();
        JsonNode job = json.readTree(created.body());
        assertThat(job.get("state").asString()).isEqualTo("QUEUED");
        assertThat(job.get("attempt").asInt()).isZero();
        assertThat(job.get("maxAttempts").asInt()).isEqualTo(5);

        var status = get("/v1/jobs/" + job.get("id").asString());
        assertThat(status.statusCode()).isEqualTo(200);
        assertThat(json.readTree(status.body()).get("id")).isEqualTo(job.get("id"));

        var attempts = get("/v1/jobs/" + job.get("id").asString() + "/attempts");
        assertThat(attempts.statusCode()).isEqualTo(200);
        assertThat(json.readTree(attempts.body()).size()).isZero();
    }

    @Test
    void runAtInTheFutureIsKept() throws Exception {
        var response = post("key-future", """
                {"type":"sleep","payload":{"durationMs":10},"runAt":"2099-01-01T00:00:00Z","maxAttempts":3}""");
        assertThat(response.statusCode()).isEqualTo(201);
        JsonNode job = json.readTree(response.body());
        assertThat(job.get("runAt").asString()).startsWith("2099-01-01T00:00");
        assertThat(job.get("maxAttempts").asInt()).isEqualTo(3);
    }

    @Test
    void unknownJobIs404() throws Exception {
        assertThat(get("/v1/jobs/" + UUID.randomUUID()).statusCode()).isEqualTo(404);
        assertThat(get("/v1/jobs/" + UUID.randomUUID() + "/attempts").statusCode()).isEqualTo(404);
    }

    // ---- FR2 ----

    @Test
    void sameKeySameRequestReturnsOriginalJob() throws Exception {
        var first = post("key-2", EFFECT);
        var second = post("key-2", EFFECT);
        assertThat(first.statusCode()).isEqualTo(201);
        assertThat(second.statusCode()).isEqualTo(200);
        assertThat(id(second)).isEqualTo(id(first));
    }

    @Test
    void keyOrderInPayloadDoesNotMakeADifferentRequest() throws Exception {
        var first = post("key-order", """
                {"type":"sleep","maxAttempts":2,"payload":{"durationMs":5}}""");
        var second = post("key-order", """
                {"payload":{"durationMs":5},"maxAttempts":2,"type":"sleep"}""");
        assertThat(second.statusCode()).isEqualTo(200);
        assertThat(id(second)).isEqualTo(id(first));
    }

    /** T2: reuse a key with a different request. */
    @Test
    void sameKeyDifferentRequestIs409AndOriginalUnchanged() throws Exception {
        var original = post("key-3", EFFECT);
        var reused = post("key-3", """
                {"type":"effect","payload":{"value":"different"}}""");
        assertThat(reused.statusCode()).isEqualTo(409);

        String payload = jdbc.sql("SELECT payload::text FROM jobs WHERE id = :id")
                .param("id", UUID.fromString(id(original)))
                .query(String.class).single();
        assertThat(payload).contains("hello");
        assertThat(countJobs()).isEqualTo(1);
    }

    /** T1: send the same submission concurrently. Repeated 20 times as the PRD requires. */
    @RepeatedTest(20)
    void concurrentIdenticalSubmissionsCreateOneJob(RepetitionInfo repetition) throws Exception {
        int threads = 16;
        String key = "concurrent-" + repetition.getCurrentRepetition();
        CountDownLatch start = new CountDownLatch(1);
        List<Future<HttpResponse<String>>> futures = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return post(key, EFFECT);
                }));
            }
            start.countDown();

            List<HttpResponse<String>> responses = new ArrayList<>();
            for (var f : futures) {
                responses.add(f.get());
            }
            assertThat(responses).allSatisfy(r -> assertThat(r.statusCode()).isIn(200, 201));
            assertThat(responses).filteredOn(r -> r.statusCode() == 201).hasSize(1);
            assertThat(responses.stream().map(this::id).distinct()).hasSize(1);
        }
        assertThat(countJobs()).isEqualTo(1);
    }

    // ---- Auth and validation ----

    @Test
    void missingOrWrongApiKeyIs401() throws Exception {
        var noKey = http.send(HttpRequest.newBuilder(uri("/v1/jobs/" + UUID.randomUUID())).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        var wrongKey = http.send(HttpRequest.newBuilder(uri("/v1/jobs/" + UUID.randomUUID()))
                .header(ApiKeyFilter.HEADER, "wrong").GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(noKey.statusCode()).isEqualTo(401);
        assertThat(wrongKey.statusCode()).isEqualTo(401);
    }

    @Test
    void healthNeedsNoApiKey() throws Exception {
        var health = http.send(HttpRequest.newBuilder(uri("/actuator/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(health.statusCode()).isEqualTo(200);
    }

    @Test
    void metricsNeedTheApiKey() throws Exception {
        var noKey = http.send(HttpRequest.newBuilder(uri("/actuator/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(noKey.statusCode()).isEqualTo(401);
        assertThat(get("/actuator/metrics").statusCode()).isEqualTo(200);
    }

    // ---- FR13 ----

    @Test
    void deadJobsAreListedAndCanBeRequeued() throws Exception {
        String id = id(post("dead-1", EFFECT));
        assertThat(post("/v1/jobs/" + id + "/requeue").statusCode()).isEqualTo(409); // still QUEUED

        // Simulate a job that used all 5 attempts.
        jdbc.sql("UPDATE jobs SET state = 'DEAD', attempt = 5 WHERE id = :id").param("id", UUID.fromString(id)).update();
        JsonNode dead = json.readTree(get("/v1/jobs?state=DEAD").body());
        assertThat(dead.size()).isEqualTo(1);
        assertThat(dead.get(0).get("id").asString()).isEqualTo(id);

        var requeued = post("/v1/jobs/" + id + "/requeue?extraAttempts=2");
        assertThat(requeued.statusCode()).isEqualTo(200);
        JsonNode job = json.readTree(requeued.body());
        assertThat(job.get("state").asString()).isEqualTo("QUEUED");
        assertThat(job.get("attempt").asInt()).isEqualTo(5);      // never reset
        assertThat(job.get("maxAttempts").asInt()).isEqualTo(7);  // raised
        assertThat(json.readTree(get("/v1/jobs?state=DEAD").body()).size()).isZero();
        assertThat(post("/v1/jobs/" + UUID.randomUUID() + "/requeue").statusCode()).isEqualTo(404);
        assertThat(get("/v1/jobs?state=NOPE").statusCode()).isEqualTo(400);
    }

    @Test
    void missingIdempotencyKeyIs400() throws Exception {
        var response = http.send(HttpRequest.newBuilder(uri("/v1/jobs"))
                .header(ApiKeyFilter.HEADER, API_KEY)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(EFFECT)).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(400);
    }

    @Test
    void invalidSubmissionsAre400() throws Exception {
        assertThat(post("bad-1", "{\"type\":\"shell\",\"payload\":{}}").statusCode()).isEqualTo(400);
        assertThat(post("bad-2", "{\"type\":\"sleep\",\"payload\":{\"durationMs\":\"10\"}}").statusCode()).isEqualTo(400);
        assertThat(post("bad-3", "{\"type\":\"sleep\",\"payload\":{\"durationMs\":10,\"x\":1}}").statusCode()).isEqualTo(400);
        assertThat(post("bad-4", "{\"type\":\"effect\"}").statusCode()).isEqualTo(400);
        assertThat(post("bad-5", "{\"type\":\"effect\",\"payload\":{\"value\":\"" + "x".repeat(300) + "\"}}").statusCode()).isEqualTo(400);
        assertThat(post("bad-6", "{\"type\":\"fail\",\"payload\":{\"failAttempts\":1},\"maxAttempts\":0}").statusCode()).isEqualTo(400);
        assertThat(post("bad-7", "not json").statusCode()).isEqualTo(400);
        assertThat(countJobs()).isZero();
    }

    // ---- helpers ----

    private HttpResponse<String> post(String idempotencyKey, String body) throws Exception {
        return http.send(HttpRequest.newBuilder(uri("/v1/jobs"))
                .header(ApiKeyFilter.HEADER, API_KEY)
                .header("Idempotency-Key", idempotencyKey)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(uri(path)).header(ApiKeyFilter.HEADER, API_KEY)
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(uri(path)).header(ApiKeyFilter.HEADER, API_KEY).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    private String id(HttpResponse<String> response) {
        return json.readTree(response.body()).get("id").asString();
    }

    private long countJobs() {
        return jdbc.sql("SELECT count(*) FROM jobs").query(Long.class).single();
    }
}
