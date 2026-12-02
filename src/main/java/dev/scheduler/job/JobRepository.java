package dev.scheduler.job;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Explicit SQL for the submit and read paths. Worker writes belong in the worker package. */
@Repository
public class JobRepository {

    private final JdbcClient jdbc;

    public JobRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Inserts the job unless its idempotency key already exists.
     *
     * <p>When two requests with the same key arrive together, PostgreSQL makes the second INSERT
     * wait for the first to commit and then do nothing, so exactly one caller gets a row back.
     * A missing run_at defaults to database time, never the API server's clock.
     */
    public Optional<Job> insertIfAbsent(NewJob job, String requestHash, String payloadJson, int maxAttempts) {
        return jdbc.sql("""
                INSERT INTO jobs (idempotency_key, request_hash, type, payload, state, attempt, max_attempts, run_at)
                VALUES (:key, :hash, :type, CAST(:payload AS jsonb), 'QUEUED', 0, :maxAttempts,
                        COALESCE(CAST(:runAt AS timestamptz), now()))
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING *
                """)
                .param("key", job.idempotencyKey())
                .param("hash", requestHash)
                .param("type", job.type().wireName())
                .param("payload", payloadJson)
                .param("maxAttempts", maxAttempts)
                .param("runAt", job.runAt())
                .query(JobRepository::mapJob)
                .optional();
    }

    public Optional<Job> findByIdempotencyKey(String key) {
        return jdbc.sql("SELECT * FROM jobs WHERE idempotency_key = :key")
                .param("key", key)
                .query(JobRepository::mapJob)
                .optional();
    }

    public Optional<Job> findById(UUID id) {
        return jdbc.sql("SELECT * FROM jobs WHERE id = :id")
                .param("id", id)
                .query(JobRepository::mapJob)
                .optional();
    }

    /** FR13: one page of jobs in a state, newest change first. */
    public List<Job> findByState(JobState state, int limit, int offset) {
        return jdbc.sql("SELECT * FROM jobs WHERE state = :state ORDER BY updated_at DESC, id LIMIT :limit OFFSET :offset")
                .param("state", state.name())
                .param("limit", limit)
                .param("offset", offset)
                .query(JobRepository::mapJob)
                .list();
    }

    /**
     * FR13: DEAD to QUEUED, due now. Raises the attempt limit by {@code extraAttempts} above the
     * attempts already used; never resets the attempt number, so history stays intact.
     * Empty if the job is not DEAD.
     */
    public Optional<Job> requeueDead(UUID id, int extraAttempts) {
        return jdbc.sql("""
                UPDATE jobs
                SET state = 'QUEUED', max_attempts = attempt + :extra, run_at = now(), updated_at = now()
                WHERE id = :id AND state = 'DEAD'
                RETURNING *
                """)
                .param("extra", extraAttempts)
                .param("id", id)
                .query(JobRepository::mapJob)
                .optional();
    }

    public List<JobAttempt> findAttempts(UUID jobId) {
        return jdbc.sql("SELECT * FROM job_attempts WHERE job_id = :id ORDER BY attempt")
                .param("id", jobId)
                .query((rs, n) -> new JobAttempt(
                        rs.getObject("job_id", UUID.class),
                        rs.getInt("attempt"),
                        rs.getString("worker_id"),
                        rs.getObject("started_at", OffsetDateTime.class),
                        rs.getObject("ended_at", OffsetDateTime.class),
                        rs.getString("outcome"),
                        rs.getString("error")))
                .list();
    }

    /** Maps a full jobs row. Public so worker code can reuse it with RETURNING *. */
    public static Job mapJob(ResultSet rs, int rowNum) throws SQLException {
        return new Job(
                rs.getObject("id", UUID.class),
                rs.getString("idempotency_key"),
                rs.getString("request_hash"),
                JobType.fromWireName(rs.getString("type")).orElseThrow(),
                rs.getString("payload"),
                JobState.valueOf(rs.getString("state")),
                rs.getInt("attempt"),
                rs.getInt("max_attempts"),
                rs.getObject("run_at", OffsetDateTime.class),
                rs.getString("lease_owner"),
                rs.getObject("lease_expires_at", OffsetDateTime.class),
                rs.getString("last_error"),
                rs.getObject("created_at", OffsetDateTime.class),
                rs.getObject("updated_at", OffsetDateTime.class));
    }
}
