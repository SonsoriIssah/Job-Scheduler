package dev.scheduler.worker;

import dev.scheduler.job.JobState;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * FR5: recovers jobs whose lease expired, for example because their worker died or froze.
 *
 * <p>Locks expired rows with {@code FOR UPDATE SKIP LOCKED}, so every worker can run a reaper at
 * the same time: each reaper takes different rows. An expired lease counts as a used attempt,
 * so a job that crashes its worker every time ends DEAD instead of looping forever (T7).
 */
@Component
public class Reaper {

    private static final Logger log = LoggerFactory.getLogger(Reaper.class);

    private final JdbcClient jdbc;
    private final LeaseRepository leases;
    private final RetryPolicy retryPolicy;
    private final TransactionTemplate tx;

    public Reaper(JdbcClient jdbc, LeaseRepository leases, RetryPolicy retryPolicy,
                  PlatformTransactionManager transactionManager) {
        this.jdbc = jdbc;
        this.leases = leases;
        this.retryPolicy = retryPolicy;
        this.tx = new TransactionTemplate(transactionManager);
    }

    private record Expired(UUID id, int attempt, String owner) {
    }

    /** Recovers at most {@code batchSize} expired jobs in one transaction. Returns how many it recovered. */
    public int reapExpired(int batchSize) {
        Integer reaped = tx.execute(status -> {
            List<Expired> expired = jdbc.sql("""
                    SELECT id, attempt, lease_owner FROM jobs
                    WHERE state = 'RUNNING' AND lease_expires_at < now()
                    ORDER BY lease_expires_at
                    LIMIT :batchSize
                    FOR UPDATE SKIP LOCKED
                    """)
                    .param("batchSize", batchSize)
                    .query((rs, n) -> new Expired(
                            rs.getObject("id", UUID.class), rs.getInt("attempt"), rs.getString("lease_owner")))
                    .list();

            int count = 0;
            for (Expired job : expired) {
                Optional<JobState> state = leases.endRunning(job.id(), job.attempt(), "LEASE_EXPIRED",
                        "lease expired (worker " + job.owner() + ")", retryPolicy.delayAfter(job.attempt()));
                if (state.isPresent()) {
                    count++;
                    log.info("lease expired jobId={} attempt={} owner={} newState={}",
                            job.id(), job.attempt(), job.owner(), state.get());
                }
            }
            return count;
        });
        return reaped == null ? 0 : reaped;
    }
}
