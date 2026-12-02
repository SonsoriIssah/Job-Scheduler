package dev.scheduler.worker;

import dev.scheduler.job.JobState;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * FR4, FR6, FR7: every write a worker makes after the claim.
 *
 * <p>The fence: every UPDATE matches {@code id}, {@code state = 'RUNNING'} and {@code attempt}.
 * Once the reaper has requeued a job, or another worker has claimed a newer attempt, these
 * conditions no longer hold and a stale worker's write matches no row. Each method returns
 * {@code false} in that case.
 *
 * <p>Lease expiry is deliberately not checked: an expired but not yet reaped lease may still
 * renew or complete. The reaper and these writes take the same row lock, so whichever runs
 * first wins and the other sees the result.
 */
@Repository
public class LeaseRepository {

    private static final int MAX_ERROR_LENGTH = 2000;

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;

    public LeaseRepository(JdbcClient jdbc, PlatformTransactionManager transactionManager) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(transactionManager);
    }

    /** Heartbeat: moves lease_expires_at to now() + lease. False means stop the handler and discard its result. */
    public boolean renew(UUID jobId, int attempt, Duration lease) {
        return jdbc.sql("""
                UPDATE jobs
                SET lease_expires_at = now() + :leaseMs * interval '1 millisecond', updated_at = now()
                WHERE id = :id AND state = 'RUNNING' AND attempt = :attempt
                """)
                .param("leaseMs", lease.toMillis())
                .param("id", jobId)
                .param("attempt", attempt)
                .update() == 1;
    }

    /** RUNNING to SUCCEEDED; clears the lease; ends the attempt row as SUCCEEDED. */
    public boolean complete(UUID jobId, int attempt) {
        return succeed(jobId, attempt, null);
    }

    /** {@link #complete} plus one effects row, in the same transaction (worker rule 4). */
    public boolean completeWithEffect(UUID jobId, int attempt, String value) {
        return succeed(jobId, attempt, Objects.requireNonNull(value));
    }

    /**
     * Ends the attempt as FAILED. If attempts remain, the job returns to QUEUED with
     * run_at = now() + retryDelay; on the last allowed attempt it becomes DEAD.
     */
    public boolean fail(UUID jobId, int attempt, String error, Duration retryDelay) {
        return Boolean.TRUE.equals(tx.execute(status ->
                endRunning(jobId, attempt, "FAILED", error, retryDelay).isPresent()));
    }

    private boolean succeed(UUID jobId, int attempt, String effectValue) {
        return Boolean.TRUE.equals(tx.execute(status -> {
            // Update the job first. If the fence rejects us, write nothing else.
            int updated = jdbc.sql("""
                    UPDATE jobs
                    SET state = 'SUCCEEDED', lease_owner = NULL, lease_expires_at = NULL,
                        last_error = NULL, updated_at = now()
                    WHERE id = :id AND state = 'RUNNING' AND attempt = :attempt
                    """)
                    .param("id", jobId)
                    .param("attempt", attempt)
                    .update();
            if (updated == 0) {
                return false;
            }
            endAttempt(jobId, attempt, "SUCCEEDED", null);
            if (effectValue != null) {
                // effects.job_id is the primary key, so a second effect for this job is impossible.
                jdbc.sql("INSERT INTO effects (job_id, value) VALUES (:id, :value)")
                        .param("id", jobId)
                        .param("value", effectValue)
                        .update();
            }
            return true;
        }));
    }

    /**
     * Shared by {@link #fail} and {@link Reaper}: moves a RUNNING attempt to QUEUED (with a delay)
     * or DEAD (if it was the last allowed attempt) and closes its history row.
     * Must run inside a transaction. Returns empty if the attempt is stale.
     */
    Optional<JobState> endRunning(UUID jobId, int attempt, String outcome, String error, Duration retryDelay) {
        String trimmedError = truncate(error);
        Optional<String> newState = jdbc.sql("""
                UPDATE jobs
                SET state = CASE WHEN attempt >= max_attempts THEN 'DEAD' ELSE 'QUEUED' END,
                    run_at = CASE WHEN attempt >= max_attempts THEN run_at
                                  ELSE now() + :delayMs * interval '1 millisecond' END,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    last_error = :error,
                    updated_at = now()
                WHERE id = :id AND state = 'RUNNING' AND attempt = :attempt
                RETURNING state
                """)
                .param("delayMs", retryDelay.toMillis())
                .param("error", trimmedError)
                .param("id", jobId)
                .param("attempt", attempt)
                .query(String.class)
                .optional();
        newState.ifPresent(s -> endAttempt(jobId, attempt, outcome, trimmedError));
        return newState.map(JobState::valueOf);
    }

    private void endAttempt(UUID jobId, int attempt, String outcome, String error) {
        jdbc.sql("""
                UPDATE job_attempts SET ended_at = now(), outcome = :outcome, error = :error
                WHERE job_id = :id AND attempt = :attempt
                """)
                .param("outcome", outcome)
                .param("error", error)
                .param("id", jobId)
                .param("attempt", attempt)
                .update();
    }

    private static String truncate(String error) {
        if (error == null || error.length() <= MAX_ERROR_LENGTH) {
            return error;
        }
        return error.substring(0, MAX_ERROR_LENGTH);
    }
}
