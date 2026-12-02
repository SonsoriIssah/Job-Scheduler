package dev.scheduler.job;

import java.util.UUID;

/** Errors the API maps to HTTP statuses. Kept together because each one is tiny. */
public final class Exceptions {

    private Exceptions() {
    }

    /** The submission is malformed. Maps to 400. */
    public static class InvalidJob extends RuntimeException {
        public InvalidJob(String message) {
            super(message);
        }
    }

    /** Maps to 404. */
    public static class JobNotFound extends RuntimeException {
        public JobNotFound(UUID id) {
            super("job " + id + " not found");
        }
    }

    /** Requeue of a job that is not DEAD. Maps to 409. */
    public static class JobNotDead extends RuntimeException {
        public JobNotDead(UUID id) {
            super("job " + id + " is not DEAD");
        }
    }

    /** The idempotency key was already used for a different request. Maps to 409. */
    public static class IdempotencyConflict extends RuntimeException {
        public IdempotencyConflict() {
            super("Idempotency-Key was already used with a different request");
        }
    }
}
