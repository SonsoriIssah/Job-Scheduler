package dev.scheduler.worker;

import dev.scheduler.job.Job;
import dev.scheduler.job.JobType;
import java.util.Map;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** The three built-in demo handlers. Payloads were validated by {@link JobType} at submit time. */
@Configuration(proxyBeanMethods = false)
class Handlers {

    /** sleep: waits durationMs, then succeeds. */
    @Bean
    JobHandler sleepHandler() {
        return new JobHandler() {
            public JobType type() {
                return JobType.SLEEP;
            }

            public String run(Job job, Map<String, Object> payload) throws InterruptedException {
                Thread.sleep(longValue(payload, "durationMs"));
                return null;
            }
        };
    }

    /** fail: fails while the attempt number is at most failAttempts, then succeeds. */
    @Bean
    JobHandler failHandler() {
        return new JobHandler() {
            public JobType type() {
                return JobType.FAIL;
            }

            public String run(Job job, Map<String, Object> payload) {
                long failAttempts = longValue(payload, "failAttempts");
                if (job.attempt() <= failAttempts) {
                    throw new IllegalStateException(
                            "failing on demand: attempt " + job.attempt() + " of the first " + failAttempts);
                }
                return null;
            }
        };
    }

    /** effect: optionally waits durationMs, then returns the value for the worker to record. */
    @Bean
    JobHandler effectHandler() {
        return new JobHandler() {
            public JobType type() {
                return JobType.EFFECT;
            }

            public String run(Job job, Map<String, Object> payload) throws InterruptedException {
                if (payload.containsKey("durationMs")) {
                    Thread.sleep(longValue(payload, "durationMs"));
                }
                return (String) payload.get("value");
            }
        };
    }

    private static long longValue(Map<String, Object> payload, String key) {
        return ((Number) payload.get(key)).longValue();
    }
}
