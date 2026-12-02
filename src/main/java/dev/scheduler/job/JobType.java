package dev.scheduler.job;

import dev.scheduler.job.Exceptions.InvalidJob;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The only job types the system runs (FR9). Each type checks its own payload at submit time,
 * so a worker never receives a payload it cannot read.
 */
public enum JobType {

    /** {@code {"durationMs": 0..600000}}: sleeps, then succeeds. */
    SLEEP("sleep") {
        @Override
        void validate(Map<String, Object> payload) {
            requireOnlyKeys(payload, Set.of("durationMs"));
            requireInt(payload, "durationMs", 0, 600_000);
        }
    },

    /** {@code {"failAttempts": 0..1000}}: fails the first N attempts, then succeeds. */
    FAIL("fail") {
        @Override
        void validate(Map<String, Object> payload) {
            requireOnlyKeys(payload, Set.of("failAttempts"));
            requireInt(payload, "failAttempts", 0, 1000);
        }
    },

    /**
     * {@code {"value": "1..256 chars", "durationMs": optional 0..600000}}: optionally sleeps, then
     * records one row in the effects table. The sleep lets failure tests catch it mid-job.
     */
    EFFECT("effect") {
        @Override
        void validate(Map<String, Object> payload) {
            if (payload.containsKey("durationMs")) {
                requireOnlyKeys(payload, Set.of("value", "durationMs"));
                requireInt(payload, "durationMs", 0, 600_000);
            } else {
                requireOnlyKeys(payload, Set.of("value"));
            }
            Object value = payload.get("value");
            if (!(value instanceof String s) || s.isEmpty() || s.length() > 256) {
                throw new InvalidJob("payload.value must be a string of 1 to 256 characters");
            }
        }
    };

    private final String wireName;

    JobType(String wireName) {
        this.wireName = wireName;
    }

    /** The name used in the API and stored in the database. */
    public String wireName() {
        return wireName;
    }

    public static Optional<JobType> fromWireName(String name) {
        return Arrays.stream(values()).filter(t -> t.wireName.equals(name)).findFirst();
    }

    /** Throws {@link InvalidJob} if the payload does not fit this type. */
    abstract void validate(Map<String, Object> payload);

    private static void requireOnlyKeys(Map<String, Object> payload, Set<String> allowed) {
        if (!allowed.equals(payload.keySet())) {
            throw new InvalidJob("payload must contain exactly these fields: " + allowed);
        }
    }

    private static void requireInt(Map<String, Object> payload, String key, long min, long max) {
        Object value = payload.get(key);
        boolean wholeNumber = value instanceof Integer || value instanceof Long;
        if (!wholeNumber || ((Number) value).longValue() < min || ((Number) value).longValue() > max) {
            throw new InvalidJob("payload." + key + " must be a whole number from " + min + " to " + max);
        }
    }
}
