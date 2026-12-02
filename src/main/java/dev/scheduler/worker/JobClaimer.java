package dev.scheduler.worker;

import dev.scheduler.job.Job;
import dev.scheduler.job.JobRepository;
import java.time.Duration;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * FR3: hands due jobs to a worker so that no two workers receive the same attempt.
 *
 * <p>One SQL statement, so one short transaction that commits before any handler runs.
 * {@code FOR UPDATE SKIP LOCKED} lets concurrent workers lock different rows instead of
 * waiting on each other or taking the same row. The attempt history row is written by the
 * same statement (worker rule 5). All times are database time.
 */
@Repository
public class JobClaimer {

    private final JdbcClient jdbc;

    public JobClaimer(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Returns the claimed jobs, already RUNNING with their new attempt number. Empty if none are due. */
    public List<Job> claim(String workerId, int freeSlots, Duration lease) {
        return jdbc.sql("""
                WITH due AS (
                    SELECT id FROM jobs
                    WHERE state = 'QUEUED' AND run_at <= now()
                    ORDER BY run_at, id
                    FOR UPDATE SKIP LOCKED
                    LIMIT :freeSlots
                ),
                claimed AS (
                    UPDATE jobs j
                    SET state = 'RUNNING',
                        attempt = j.attempt + 1,
                        lease_owner = :workerId,
                        lease_expires_at = now() + :leaseMs * interval '1 millisecond',
                        updated_at = now()
                    FROM due
                    WHERE j.id = due.id
                    RETURNING j.*
                ),
                history AS (
                    INSERT INTO job_attempts (job_id, attempt, worker_id, started_at)
                    SELECT id, attempt, :workerId, now() FROM claimed
                )
                SELECT * FROM claimed
                """)
                .param("freeSlots", freeSlots)
                .param("workerId", workerId)
                .param("leaseMs", lease.toMillis())
                .query(JobRepository::mapJob)
                .list();
    }
}
