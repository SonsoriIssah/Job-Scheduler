package dev.scheduler.worker;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * FR7 backoff. PRD default: 2 s doubled per attempt, capped at 5 min, then jittered to 50-100%.
 * A pure function, so it is unit-tested without a database. Built in {@link WorkerConfig}.
 */
public class RetryPolicy {

    private final Duration base;
    private final Duration cap;

    public RetryPolicy(Duration base, Duration cap) {
        this.base = base;
        this.cap = cap;
    }

    /** Delay after {@code failedAttempt} failed, with random jitter. */
    public Duration delayAfter(int failedAttempt) {
        return delayAfter(failedAttempt, ThreadLocalRandom.current().nextDouble());
    }

    /**
     * Delay before the next attempt after {@code failedAttempt} (1 = the first attempt failed).
     *
     * @param random a value in [0, 1). 0 gives 50% of the capped delay, values near 1 give almost 100%.
     */
    public Duration delayAfter(int failedAttempt, double random) {
        long capMillis = cap.toMillis();
        int doublings = Math.max(0, failedAttempt - 1);
        // Stop doubling once past the cap; this also avoids overflowing the shift.
        long uncapped = doublings >= 40 ? Long.MAX_VALUE : base.toMillis() << doublings;
        long capped = (uncapped < 0 || uncapped > capMillis) ? capMillis : uncapped;
        return Duration.ofMillis((long) (capped * (0.5 + 0.5 * random)));
    }
}
