package dev.scheduler.worker;

import dev.scheduler.config.SchedulerProperties;
import dev.scheduler.job.Job;
import dev.scheduler.job.JobType;
import java.net.InetAddress;
import java.time.Duration;
import java.util.EnumMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * The worker process. Runs only when {@code scheduler.worker.enabled=true}.
 *
 * <ol>
 *   <li>A poll thread claims up to the number of free slots (worker rule 1), or sleeps when nothing is due.</li>
 *   <li>Each claimed attempt runs on a handler thread.</li>
 *   <li>A timer renews the attempt's lease every heartbeat interval (rule 2). If renewal is
 *       rejected, the handler is interrupted and its result discarded. The same timer enforces
 *       the maximum run time (FR11).</li>
 *   <li>Another timer runs the reaper every reaper interval.</li>
 *   <li>On shutdown (FR12) the worker stops claiming, waits for running handlers, and leaves any
 *       still running to lease expiry.</li>
 * </ol>
 */
@Component
@ConditionalOnProperty(name = "scheduler.worker.enabled", havingValue = "true")
public class WorkerLoop implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerLoop.class);

    private enum StopReason { LEASE_LOST, TIMED_OUT }

    private final JobClaimer claimer;
    private final LeaseRepository leases;
    private final Reaper reaper;
    private final RetryPolicy retryPolicy;
    private final WorkerMetrics metrics;
    private final JsonMapper jsonMapper;
    private final SchedulerProperties.Worker config;
    private final Map<JobType, JobHandler> handlers = new EnumMap<>(JobType.class);
    private final String workerId;
    private final Semaphore freeSlots;

    private ExecutorService handlerPool;
    private ScheduledExecutorService timers;
    private Thread pollThread;
    private volatile boolean running;

    public WorkerLoop(JobClaimer claimer, LeaseRepository leases, Reaper reaper, RetryPolicy retryPolicy,
                      WorkerMetrics metrics, JsonMapper jsonMapper, SchedulerProperties props,
                      List<JobHandler> handlerBeans) {
        this.claimer = claimer;
        this.leases = leases;
        this.reaper = reaper;
        this.retryPolicy = retryPolicy;
        this.metrics = metrics;
        this.jsonMapper = jsonMapper;
        this.config = props.worker();
        handlerBeans.forEach(h -> handlers.put(h.type(), h));
        for (JobType type : JobType.values()) {
            if (!handlers.containsKey(type)) {
                throw new IllegalStateException("no handler registered for job type " + type);
            }
        }
        this.workerId = (config.id() == null || config.id().isBlank()) ? defaultWorkerId() : config.id();
        this.freeSlots = new Semaphore(config.slots());
    }

    // ---- lifecycle ----

    @Override
    public void start() {
        running = true;
        handlerPool = Executors.newFixedThreadPool(config.slots(), namedThreads("handler"));
        // One timer thread per slot for heartbeats, plus one for the reaper.
        timers = Executors.newScheduledThreadPool(config.slots() + 1, namedThreads("timer"));
        long reaperMs = config.reaperInterval().toMillis();
        timers.scheduleWithFixedDelay(this::reapQuietly, reaperMs, reaperMs, TimeUnit.MILLISECONDS);
        pollThread = new Thread(this::pollLoop, "poller");
        pollThread.start();
        log.info("worker started workerId={} slots={} lease={}", workerId, config.slots(), config.lease());
    }

    /** FR12: stop claiming, give running handlers the grace period, then let remaining leases expire. */
    @Override
    public void stop() {
        log.info("worker stopping workerId={}", workerId);
        running = false;
        pollThread.interrupt();
        try {
            pollThread.join();
            handlerPool.shutdown();
            if (!handlerPool.awaitTermination(config.shutdownGrace().toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("handlers still running after the grace period; their leases will expire");
                handlerPool.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            handlerPool.shutdownNow();
        }
        timers.shutdownNow();
        log.info("worker stopped workerId={}", workerId);
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    public String workerId() {
        return workerId;
    }

    // ---- claiming ----

    private void pollLoop() {
        while (running) {
            try {
                int free = freeSlots.availablePermits();
                if (free == 0) {
                    // Wait until a handler finishes and gives a slot back.
                    freeSlots.acquire();
                    freeSlots.release();
                    continue;
                }
                List<Job> claimed = metrics.timeClaim(() -> claimer.claim(workerId, free, config.lease()));
                if (claimed.isEmpty()) {
                    Thread.sleep(config.idlePollInterval().toMillis());
                    continue;
                }
                for (Job job : claimed) {
                    metrics.claimed(job);
                    // Only this thread takes permits, so a slot counted above is still free.
                    freeSlots.acquireUninterruptibly();
                    handlerPool.execute(() -> runAttempt(job));
                }
            } catch (InterruptedException e) {
                return; // shutting down
            } catch (RuntimeException e) {
                log.warn("claim failed, will retry: {}", e.getMessage());
                if (!sleepQuietly(config.idlePollInterval())) {
                    return;
                }
            }
        }
    }

    // ---- running one attempt ----

    private void runAttempt(Job job) {
        MDC.put("jobId", job.id().toString());
        MDC.put("attempt", String.valueOf(job.attempt()));
        MDC.put("workerId", workerId);
        Thread handlerThread = Thread.currentThread();
        AtomicReference<StopReason> stopReason = new AtomicReference<>();
        long startedNanos = System.nanoTime();
        long heartbeatMs = config.heartbeatInterval().toMillis();
        ScheduledFuture<?> heartbeat = timers.scheduleAtFixedRate(
                () -> heartbeat(job, handlerThread, stopReason, startedNanos),
                heartbeatMs, heartbeatMs, TimeUnit.MILLISECONDS);
        log.info("attempt started type={}", job.type().wireName());
        try {
            String effect = handlers.get(job.type()).run(job, parsePayload(job));
            heartbeat.cancel(false);
            if (stopReason.get() == StopReason.LEASE_LOST) {
                discard();
            } else if (stopReason.get() == StopReason.TIMED_OUT) {
                failAttempt(job, "exceeded max run time " + config.maxRunTime());
            } else {
                complete(job, effect);
            }
        } catch (InterruptedException e) {
            heartbeat.cancel(false);
            if (stopReason.get() == StopReason.LEASE_LOST) {
                discard();
            } else if (stopReason.get() == StopReason.TIMED_OUT) {
                failAttempt(job, "exceeded max run time " + config.maxRunTime());
            } else {
                log.warn("attempt interrupted by shutdown; its lease will expire and the reaper will retry it");
            }
        } catch (Exception e) {
            heartbeat.cancel(false);
            if (stopReason.get() == StopReason.LEASE_LOST) {
                discard();
            } else {
                failAttempt(job, e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        } finally {
            Thread.interrupted(); // clear a late interrupt from the heartbeat timer
            freeSlots.release();
            MDC.clear();
        }
    }

    /** Runs on a timer thread. Renews the lease or stops the handler. */
    private void heartbeat(Job job, Thread handlerThread, AtomicReference<StopReason> stopReason, long startedNanos) {
        if (stopReason.get() != null) {
            return;
        }
        if (System.nanoTime() - startedNanos > config.maxRunTime().toNanos()) {
            if (stopReason.compareAndSet(null, StopReason.TIMED_OUT)) {
                log.warn("attempt exceeded max run time, stopping jobId={} attempt={}", job.id(), job.attempt());
                handlerThread.interrupt();
            }
            return;
        }
        try {
            if (!leases.renew(job.id(), job.attempt(), config.lease())) {
                if (stopReason.compareAndSet(null, StopReason.LEASE_LOST)) {
                    log.warn("stale attempt: renewal rejected, stopping handler jobId={} attempt={}",
                            job.id(), job.attempt());
                    handlerThread.interrupt();
                }
            }
        } catch (RuntimeException e) {
            // Database unreachable. Keep trying; if the lease expires meanwhile, the next renewal is rejected.
            log.warn("heartbeat failed jobId={} attempt={}: {}", job.id(), job.attempt(), e.getMessage());
        }
    }

    private void complete(Job job, String effect) {
        Boolean accepted = retryWrite(() -> effect != null
                ? leases.completeWithEffect(job.id(), job.attempt(), effect)
                : leases.complete(job.id(), job.attempt()));
        if (Boolean.TRUE.equals(accepted)) {
            metrics.succeeded();
            log.info("attempt succeeded");
        } else if (Boolean.FALSE.equals(accepted)) {
            metrics.stale();
            log.warn("stale attempt: completion rejected, result discarded");
        }
    }

    private void failAttempt(Job job, String error) {
        Duration delay = retryPolicy.delayAfter(job.attempt());
        Boolean accepted = retryWrite(() -> leases.fail(job.id(), job.attempt(), error, delay));
        if (Boolean.TRUE.equals(accepted)) {
            metrics.failed();
            log.info("attempt failed, retry not before {} unless it was the last attempt: {}", delay, error);
        } else if (Boolean.FALSE.equals(accepted)) {
            metrics.stale();
            log.warn("stale attempt: failure rejected");
        }
    }

    private void discard() {
        metrics.stale();
        log.warn("stale attempt: lease lost, result discarded");
    }

    /**
     * Retries a completion or failure write while the database is unreachable. Returns null if it
     * gave up; the lease then expires and the reaper retries the job, which is safe because of the fence.
     */
    private Boolean retryWrite(Supplier<Boolean> write) {
        for (int i = 1; i <= 5; i++) {
            try {
                return write.get();
            } catch (RuntimeException e) {
                log.warn("write failed (try {} of 5): {}", i, e.getMessage());
                if (!sleepQuietly(Duration.ofSeconds(i))) {
                    break;
                }
            }
        }
        log.error("gave up writing the attempt result; the lease will expire and the job will be retried");
        return null;
    }

    private void reapQuietly() {
        try {
            int reaped = reaper.reapExpired(config.reaperBatchSize());
            if (reaped > 0) {
                metrics.reaped(reaped);
            }
        } catch (RuntimeException e) {
            log.warn("reaper failed, will retry: {}", e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> parsePayload(Job job) {
        return jsonMapper.readValue(job.payloadJson(), Map.class);
    }

    // ---- helpers ----

    private static boolean sleepQuietly(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static java.util.concurrent.ThreadFactory namedThreads(String prefix) {
        AtomicInteger n = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-" + n.incrementAndGet());
            t.setDaemon(false);
            return t;
        };
    }

    private static String defaultWorkerId() {
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "worker";
        }
        byte[] random = new byte[2];
        ThreadLocalRandom.current().nextBytes(random);
        return host + "-" + ProcessHandle.current().pid() + "-" + HexFormat.of().formatHex(random);
    }
}
