package dev.scheduler.worker;

import dev.scheduler.job.Job;
import dev.scheduler.job.JobType;
import java.util.Map;

/**
 * Code for one job type (FR9). Only handlers registered as Spring beans can run; there is no way
 * to run uploaded code or shell commands.
 */
public interface JobHandler {

    JobType type();

    /**
     * Runs one attempt. Throw to fail it. Must stop promptly when the thread is interrupted,
     * because that is how the worker stops an attempt whose lease was lost or that ran too long.
     *
     * @return a value to record in the effects table together with completion, or null for none
     */
    String run(Job job, Map<String, Object> payload) throws Exception;
}
