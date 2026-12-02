package dev.scheduler.worker;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

/** PRD: 2 s doubled per attempt, capped at 5 min, then jittered to 50-100%. Plain unit test, no database. */
class RetryPolicyTest {

    private final RetryPolicy policy = new RetryPolicy(Duration.ofSeconds(2), Duration.ofMinutes(5));

    @Test
    void lowestJitterIsHalfTheDelay() {
        assertThat(policy.delayAfter(1, 0.0)).isEqualTo(Duration.ofSeconds(1));  // 2 s * 50%
        assertThat(policy.delayAfter(2, 0.0)).isEqualTo(Duration.ofSeconds(2));  // 4 s * 50%
        assertThat(policy.delayAfter(3, 0.0)).isEqualTo(Duration.ofSeconds(4));  // 8 s * 50%
    }

    @Test
    void highestJitterIsAlmostTheFullDelay() {
        Duration d = policy.delayAfter(1, 0.999_999);
        assertThat(d).isLessThanOrEqualTo(Duration.ofSeconds(2)).isGreaterThan(Duration.ofMillis(1_990));
    }

    @Test
    void delayIsCappedAtFiveMinutes() {
        assertThat(policy.delayAfter(30, 0.0)).isEqualTo(Duration.ofSeconds(150));
        assertThat(policy.delayAfter(1_000, 0.999_999)).isLessThanOrEqualTo(Duration.ofMinutes(5));
    }
}
