package dev.scheduler.api;

import dev.scheduler.api.ApiModels.AttemptResponse;
import dev.scheduler.api.ApiModels.JobResponse;
import dev.scheduler.api.ApiModels.SubmitJobRequest;
import dev.scheduler.job.Exceptions.InvalidJob;
import dev.scheduler.job.JobService;
import dev.scheduler.job.JobState;
import dev.scheduler.job.JobType;
import dev.scheduler.job.NewJob;
import dev.scheduler.job.SubmitResult;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/v1/jobs")
public class JobController {

    static final int MAX_KEY_LENGTH = 255;

    private final JobService jobService;

    public JobController(JobService jobService) {
        this.jobService = jobService;
    }

    /** 201 for a new job, 200 for a repeat of an earlier identical submission. */
    @PostMapping
    public ResponseEntity<JobResponse> submit(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestBody SubmitJobRequest body) {
        if (idempotencyKey.isBlank() || idempotencyKey.length() > MAX_KEY_LENGTH) {
            throw new InvalidJob("Idempotency-Key must be 1 to " + MAX_KEY_LENGTH + " characters");
        }
        if (body.type() == null) {
            throw new InvalidJob("type is required");
        }
        JobType type = JobType.fromWireName(body.type())
                .orElseThrow(() -> new InvalidJob("unknown type: " + body.type()));
        if (body.payload() == null) {
            throw new InvalidJob("payload is required");
        }

        SubmitResult result = jobService.submit(
                new NewJob(idempotencyKey, type, body.payload(), body.runAt(), body.maxAttempts()));

        JobResponse response = JobResponse.from(result.job());
        return result.created()
                ? ResponseEntity.created(URI.create("/v1/jobs/" + response.id())).body(response)
                : ResponseEntity.status(HttpStatus.OK).body(response);
    }

    @GetMapping("/{id}")
    public JobResponse get(@PathVariable UUID id) {
        return JobResponse.from(jobService.get(id));
    }

    @GetMapping("/{id}/attempts")
    public List<AttemptResponse> attempts(@PathVariable UUID id) {
        return jobService.attempts(id).stream().map(AttemptResponse::from).toList();
    }

    /** FR13: GET /v1/jobs?state=DEAD&page=0&size=50 */
    @GetMapping
    public List<JobResponse> list(
            @RequestParam String state,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "50") int size) {
        JobState parsed;
        try {
            parsed = JobState.valueOf(state);
        } catch (IllegalArgumentException e) {
            throw new InvalidJob("unknown state: " + state);
        }
        return jobService.list(parsed, page, size).stream().map(JobResponse::from).toList();
    }

    /** FR13: requeue a DEAD job. 409 if it is not DEAD. */
    @PostMapping("/{id}/requeue")
    public JobResponse requeue(
            @PathVariable UUID id,
            @RequestParam(defaultValue = "1") int extraAttempts) {
        return JobResponse.from(jobService.requeue(id, extraAttempts));
    }
}
