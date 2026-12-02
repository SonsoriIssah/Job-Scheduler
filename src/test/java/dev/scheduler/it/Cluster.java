package dev.scheduler.it;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * A real system for failure tests: one PostgreSQL container plus API and worker processes started
 * from the packaged jar. Killing a node is a real process kill, not a simulation.
 *
 * <p>Uses short timings so tests finish quickly: 3 s lease, 1 s heartbeat and reaper,
 * 500 ms retry base.
 */
final class Cluster implements AutoCloseable {

    static final String API_KEY = "it-api-key";
    static final Duration LEASE = Duration.ofSeconds(3);
    static final Duration RETRY_BASE = Duration.ofMillis(500);
    static final Duration IDLE_POLL = Duration.ofMillis(200);

    private static final Path JAR = Path.of(System.getProperty("app.jar", "target/job-scheduler-0.0.1-SNAPSHOT.jar"));
    private static final AtomicInteger NODE_COUNTER = new AtomicInteger();

    record Node(String name, Process process, int port, Path log) {
        String logText() {
            try {
                return Files.readString(log);
            } catch (IOException e) {
                return "";
            }
        }
    }

    private final PostgreSQLContainer db;
    private final int dbPort;
    private final Path logDir;
    private final Map<String, Node> nodes = new ConcurrentHashMap<>();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    Cluster(String testName) throws IOException {
        if (!Files.exists(JAR)) {
            throw new IllegalStateException("jar not found at " + JAR + "; run ./mvnw verify, which packages before integration tests");
        }
        logDir = Files.createDirectories(Path.of("target", "it-logs", testName));
        // A fixed host port, so the database keeps its address across a container restart (T8).
        dbPort = freePort();
        db = new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"))
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                        new PortBinding(Ports.Binding.bindPort(dbPort), new ExposedPort(5432))));
        db.start();
    }

    String jdbcUrl() {
        return "jdbc:postgresql://" + db.getHost() + ":" + dbPort + "/" + db.getDatabaseName();
    }

    // ---- nodes ----

    Node startApi() {
        return start("api-" + NODE_COUNTER.incrementAndGet(), false);
    }

    Node startWorker() {
        return start("worker-" + NODE_COUNTER.incrementAndGet(), true);
    }

    private Node start(String name, boolean worker) {
        try {
            int port = freePort();
            Path log = logDir.resolve(name + ".log");
            ProcessBuilder pb = new ProcessBuilder(javaBinary(), "-jar", JAR.toAbsolutePath().toString())
                    .redirectErrorStream(true)
                    .redirectOutput(log.toFile());
            Map<String, String> env = pb.environment();
            env.put("SPRING_DATASOURCE_URL", jdbcUrl());
            env.put("SPRING_DATASOURCE_USERNAME", db.getUsername());
            env.put("SPRING_DATASOURCE_PASSWORD", db.getPassword());
            env.put("SPRING_DATASOURCE_HIKARI_CONNECTION_TIMEOUT", "2000");
            env.put("SCHEDULER_API_KEY", API_KEY);
            env.put("SERVER_PORT", String.valueOf(port));
            env.put("SCHEDULER_WORKER_ENABLED", String.valueOf(worker));
            env.put("SCHEDULER_WORKER_ID", name);
            env.put("SCHEDULER_WORKER_LEASE", LEASE.toMillis() + "ms");
            env.put("SCHEDULER_WORKER_HEARTBEAT_INTERVAL", "1s");
            env.put("SCHEDULER_WORKER_REAPER_INTERVAL", "1s");
            env.put("SCHEDULER_WORKER_IDLE_POLL_INTERVAL", IDLE_POLL.toMillis() + "ms");
            env.put("SCHEDULER_RETRY_BASE", RETRY_BASE.toMillis() + "ms");
            Node node = new Node(name, pb.start(), port, log);
            nodes.put(name, node);
            return node;
        } catch (IOException e) {
            throw new IllegalStateException("could not start " + name, e);
        }
    }

    /** Waits until the node's health endpoint answers. */
    void awaitReady(Node node) {
        await(Duration.ofSeconds(90), () -> {
            if (!node.process().isAlive()) {
                throw new IllegalStateException(node.name() + " exited; see " + node.log());
            }
            try {
                return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + node.port() + "/actuator/health"))
                        .GET().build(), HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
            } catch (IOException | InterruptedException e) {
                return false;
            }
        }, node.name() + " ready");
    }

    Node node(String name) {
        return nodes.get(name);
    }

    /** A real crash: SIGKILL on Linux and macOS, TerminateProcess on Windows. No shutdown hooks run. */
    void kill(Node node) throws InterruptedException {
        node.process().destroyForcibly().waitFor();
        nodes.remove(node.name());
    }

    /** Freezes the process (SIGSTOP). Unix only. */
    void pause(Node node) throws Exception {
        signal(node, "-STOP");
    }

    void resume(Node node) throws Exception {
        signal(node, "-CONT");
    }

    private static void signal(Node node, String signal) throws Exception {
        int exit = new ProcessBuilder("kill", signal, String.valueOf(node.process().pid())).inheritIO().start().waitFor();
        if (exit != 0) {
            throw new IllegalStateException("kill " + signal + " failed");
        }
    }

    /** Restarts the PostgreSQL container. Data survives; every open connection is broken. */
    void restartDatabase() {
        DockerClientFactory.instance().client().restartContainerCmd(db.getContainerId()).withTimeout(5).exec();
        await(Duration.ofSeconds(60), () -> {
            try (Connection c = DriverManager.getConnection(jdbcUrl(), db.getUsername(), db.getPassword())) {
                return c.isValid(2);
            } catch (SQLException e) {
                return false;
            }
        }, "database back after restart");
    }

    // ---- HTTP ----

    /** Submits through the given node. Returns the response, or throws if the node is unreachable. */
    HttpResponse<String> submit(Node node, String idempotencyKey, String body) throws IOException, InterruptedException {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + node.port() + "/v1/jobs"))
                .timeout(Duration.ofSeconds(10))
                .header("X-API-Key", API_KEY)
                .header("Idempotency-Key", idempotencyKey)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    /** Submits and returns the job ID; fails the test on anything but 200 or 201. */
    String submitOk(Node node, String idempotencyKey, String body) throws IOException, InterruptedException {
        HttpResponse<String> response = submit(node, idempotencyKey, body);
        if (response.statusCode() != 200 && response.statusCode() != 201) {
            throw new AssertionError("submit failed: " + response.statusCode() + " " + response.body());
        }
        return extractId(response.body());
    }

    static String extractId(String json) {
        int i = json.indexOf("\"id\":\"") + 6;
        return json.substring(i, json.indexOf('"', i));
    }

    // ---- database reads ----

    record JobRow(String state, int attempt, String leaseOwner, String lastError) {
    }

    record AttemptRow(int attempt, String workerId, java.sql.Timestamp startedAt, java.sql.Timestamp endedAt,
                      String outcome, String error) {
    }

    JobRow job(String id) {
        return query("SELECT state, attempt, lease_owner, last_error FROM jobs WHERE id = ?::uuid",
                rs -> new JobRow(rs.getString(1), rs.getInt(2), rs.getString(3), rs.getString(4)), id).getFirst();
    }

    List<AttemptRow> attempts(String id) {
        return query("SELECT attempt, worker_id, started_at, ended_at, outcome, error FROM job_attempts "
                        + "WHERE job_id = ?::uuid ORDER BY attempt",
                rs -> new AttemptRow(rs.getInt(1), rs.getString(2), rs.getTimestamp(3), rs.getTimestamp(4),
                        rs.getString(5), rs.getString(6)), id);
    }

    long count(String sql, Object... params) {
        return query(sql, rs -> rs.getLong(1), params).getFirst();
    }

    interface RowMapper<T> {
        T map(ResultSet rs) throws SQLException;
    }

    <T> List<T> query(String sql, RowMapper<T> mapper, Object... params) {
        try (Connection c = DriverManager.getConnection(jdbcUrl(), db.getUsername(), db.getPassword());
             PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            List<T> rows = new ArrayList<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(mapper.map(rs));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    // ---- waiting ----

    /** Polls a condition instead of sleeping a fixed time (PRD risk: flaky timing tests). */
    static void await(Duration timeout, BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted waiting for " + description);
            }
        }
        throw new AssertionError("timed out after " + timeout + " waiting for " + description);
    }

    static int repeats() {
        return Integer.getInteger("it.repeats", 3);
    }

    @Override
    public void close() {
        nodes.values().forEach(n -> n.process().destroyForcibly());
        db.stop();
    }

    private static String javaBinary() {
        return Path.of(System.getProperty("java.home"), "bin", "java").toString();
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
