package dev.scheduler.job;

/** {@code created} is false when an earlier identical submission was returned instead. */
public record SubmitResult(Job job, boolean created) {
}
