package dev.scheduler.job;

import dev.scheduler.config.SchedulerProperties;
import dev.scheduler.job.Exceptions.IdempotencyConflict;
import dev.scheduler.job.Exceptions.InvalidJob;
import dev.scheduler.job.Exceptions.JobNotDead;
import dev.scheduler.job.Exceptions.JobNotFound;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class JobService {

    private static final Logger log = LoggerFactory.getLogger(JobService.class);

    private final JobRepository jobs;
    private final RequestHasher hasher;
    private final SchedulerProperties props;

    public JobService(JobRepository jobs, RequestHasher hasher, SchedulerProperties props) {
        this.jobs = jobs;
        this.hasher = hasher;
        this.props = props;
    }

    /**
     * FR1 and FR2. The same key with the same request returns the original job. The same key
     * with a different request throws {@link IdempotencyConflict}.
     */
    public SubmitResult submit(NewJob request) {
        request.type().validate(request.payload());
        if (request.maxAttempts() != null && (request.maxAttempts() < 1 || request.maxAttempts() > 100)) {
            throw new InvalidJob("maxAttempts must be from 1 to 100");
        }
        String payloadJson = hasher.canonicalPayload(request.payload());
        if (payloadJson.getBytes(StandardCharsets.UTF_8).length > props.maxPayloadBytes()) {
            throw new InvalidJob("payload is larger than " + props.maxPayloadBytes() + " bytes");
        }
        String hash = hasher.hash(request);
        int maxAttempts = request.maxAttempts() != null ? request.maxAttempts() : props.defaultMaxAttempts();

        var inserted = jobs.insertIfAbsent(request, hash, payloadJson, maxAttempts);
        if (inserted.isPresent()) {
            // Never log the payload (PRD quality requirement).
            log.info("job submitted id={} type={}", inserted.get().id(), request.type().wireName());
            return new SubmitResult(inserted.get(), true);
        }

        // The key exists and its row is committed (our INSERT waited for it), so this read sees it.
        Job existing = jobs.findByIdempotencyKey(request.idempotencyKey()).orElseThrow();
        if (!existing.requestHash().equals(hash)) {
            log.info("idempotency key reused with a different request, job id={}", existing.id());
            throw new IdempotencyConflict();
        }
        return new SubmitResult(existing, false);
    }

    public Job get(UUID id) {
        return jobs.findById(id).orElseThrow(() -> new JobNotFound(id));
    }

    public List<JobAttempt> attempts(UUID id) {
        get(id); // 404 if the job does not exist
        return jobs.findAttempts(id);
    }

    /** FR13: page is 0-based; size is 1 to 200. */
    public List<Job> list(JobState state, int page, int size) {
        if (page < 0 || size < 1 || size > 200) {
            throw new InvalidJob("page must be >= 0 and size from 1 to 200");
        }
        return jobs.findByState(state, size, page * size);
    }

    /** FR13: requeue a DEAD job with {@code extraAttempts} more attempts. */
    public Job requeue(UUID id, int extraAttempts) {
        if (extraAttempts < 1 || extraAttempts > 100) {
            throw new InvalidJob("extraAttempts must be from 1 to 100");
        }
        var requeued = jobs.requeueDead(id, extraAttempts);
        if (requeued.isEmpty()) {
            get(id); // 404 if missing
            throw new JobNotDead(id);
        }
        log.info("job requeued id={} maxAttempts={}", id, requeued.get().maxAttempts());
        return requeued.get();
    }
}
