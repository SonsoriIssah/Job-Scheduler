# Distributed Job Scheduler

A Java 21 and Spring Boot 4 service that runs jobs across several worker processes and recovers them when a worker dies. PostgreSQL is both the queue and the source of truth: workers claim jobs with `FOR UPDATE SKIP LOCKED`, hold time-limited leases renewed by heartbeats, and every worker write is fenced on the attempt number, so a stale worker cannot change a newer attempt.

**Status: in progress.** All Must requirements (FR1–FR10) and FR11–FR13 are built. T1–T4 and T6–T8 pass locally. T5 needs Linux (it pauses a process with SIGSTOP) and runs only in CI. Measurements and AWS (FR14) are not done.

## Run it

Requirements: JDK 21 or later, and Docker.

```powershell
Copy-Item .env.example .env   # then set both values
docker compose up --build
```

This starts PostgreSQL, one API on `localhost:8080` and two workers. Add workers with `docker compose up --build --scale worker=4`.

Submit and read a job (PowerShell, using the key from `.env`):

```powershell
$key = "your-key"
$job = Invoke-RestMethod -Method Post http://localhost:8080/v1/jobs -ContentType application/json `
  -Headers @{ "X-API-Key" = $key; "Idempotency-Key" = "demo-1" } `
  -Body '{"type":"effect","payload":{"value":"hello"}}'
Invoke-RestMethod http://localhost:8080/v1/jobs/$($job.id) -Headers @{ "X-API-Key" = $key }
Invoke-RestMethod http://localhost:8080/v1/jobs/$($job.id)/attempts -Headers @{ "X-API-Key" = $key }
```

## Test

```powershell
.\mvnw.cmd verify
```

Docker must be running. This runs three layers:

| Layer | Classes | What it proves |
| --- | --- | --- |
| Unit | `RetryPolicyTest` | Backoff doubling, cap and jitter range |
| PostgreSQL (Testcontainers, in-JVM) | `JobApiTest`, `ClaimContractTest`, `LeaseContractTest` | T1, T2, FR13, auth, validation; no duplicate claims under 8 concurrent claimers (20 runs); fencing of stale renew, complete, fail and effect |
| Process (`*IT`, after `package`) | `WorkerFailureIT`, `DatabaseRestartIT` | T3–T8 with real API and worker processes started from the jar, killed with SIGKILL, paused with SIGSTOP, and a real PostgreSQL restart |

Crash tests repeat 3 times locally. CI repeats them 20 times, as the PRD requires: `.\mvnw.cmd verify "-Dit.repeats=20"`. Process logs go to `target/it-logs/`.

The process tests use short timings (3 s lease, 1 s heartbeat and reaper, 500 ms retry base) so they finish in minutes.

## Acceptance tests

| ID | Test | Where | Local result |
| --- | --- | --- | --- |
| T1 | Same submission sent concurrently | `JobApiTest` (16 threads, 20 runs) | Pass |
| T2 | Key reused with a different request | `JobApiTest` | Pass |
| T3 | 4 workers drain 300 jobs | `WorkerFailureIT` | Pass |
| T4 | Kill a worker mid-job | `WorkerFailureIT` | Pass |
| T5 | Pause a worker past its lease, resume after reclaim | `WorkerFailureIT` | Skipped on Windows; runs in CI |
| T6 | Always-failing job | `WorkerFailureIT` | Pass |
| T7 | Crash the worker on every attempt | `WorkerFailureIT` | Pass |
| T8 | Restart PostgreSQL under load | `DatabaseRestartIT` | Pass |

## How it works

| Part | Class | Key rule |
| --- | --- | --- |
| Submit, idempotency | `JobService`, `JobRepository.insertIfAbsent`, `RequestHasher` | `INSERT … ON CONFLICT DO NOTHING`, then compare the SHA-256 of the canonical request |
| Claim | `JobClaimer` | One statement: lock due rows with SKIP LOCKED, mark RUNNING, raise the attempt number, insert the history row |
| Heartbeat | `WorkerLoop.heartbeat`, `LeaseRepository.renew` | Renew every heartbeat interval; if renewal updates no row, interrupt the handler and discard its result |
| Complete, fail | `LeaseRepository` | Every update matches `id`, `state = 'RUNNING'` and `attempt`. The effect insert shares the completion transaction |
| Reaper | `Reaper` | Lock expired leases with SKIP LOCKED; requeue with backoff, or DEAD on the last attempt |
| Backoff | `RetryPolicy` | 2 s doubled per attempt, capped at 5 min, jittered to 50–100% |
| Max run time (FR11) | `WorkerLoop.heartbeat` | An attempt past `max-run-time` is interrupted and failed |
| Graceful shutdown (FR12) | `WorkerLoop.stop` | Stop claiming, wait `shutdown-grace`, leave the rest to lease expiry |

All times (run_at, leases, history) come from the database's `now()`, never a JVM clock.

## API

`/v1` endpoints and `/actuator/metrics` need the `X-API-Key` header. Errors use RFC 9457 problem JSON.

| Endpoint | Responses |
| --- | --- |
| `POST /v1/jobs` (needs `Idempotency-Key`) | 201 new; 200 repeat; 409 key reused with a different request; 400; 401 |
| `GET /v1/jobs/{id}` | 200; 401; 404 |
| `GET /v1/jobs/{id}/attempts` | 200; 401; 404 |
| `GET /v1/jobs?state=DEAD&page=0&size=50` | 200; 400; 401 |
| `POST /v1/jobs/{id}/requeue?extraAttempts=1` | 200; 401; 404; 409 not DEAD |
| `GET /actuator/health` | 200, no key |
| `GET /actuator/metrics/{name}` | 200 with key |

Request body: `{"type": "...", "payload": {...}, "runAt": "2027-03-01T10:00:00Z", "maxAttempts": 5}`. `runAt` and `maxAttempts` are optional.

| Type | Payload |
| --- | --- |
| `sleep` | `{"durationMs": 0..600000}` |
| `fail` | `{"failAttempts": 0..1000}`: fails the first N attempts, then succeeds |
| `effect` | `{"value": "1–256 chars", "durationMs": optional}`: writes one row to `effects` on success |

A requeue sets `maxAttempts` to the attempts already used plus `extraAttempts`; the attempt number is never reset.

Metrics: `scheduler.claim.latency` and `scheduler.queue.delay` (p50, p95), `scheduler.attempts{outcome=succeeded|failed|stale}`, `scheduler.attempts.claimed`, `scheduler.leases.reaped`. Logs are structured JSON in Docker (logstash format), with `jobId`, `attempt` and `workerId` on worker lines. Payloads are never logged.

## Configuration

Settings live in `src/main/resources/application.properties` and can be overridden with environment variables (for example `SCHEDULER_WORKER_LEASE=30s`).

| Setting | Default |
| --- | --- |
| `scheduler.worker.lease` | 30 s |
| `scheduler.worker.heartbeat-interval` | 10 s |
| `scheduler.worker.reaper-interval` | 5 s |
| `scheduler.worker.idle-poll-interval` | 1 s |
| `scheduler.worker.slots` | 4 |
| `scheduler.worker.max-run-time` | 10 min |
| `scheduler.default-max-attempts` | 5 |
| `scheduler.retry.base` / `cap` | 2 s / 5 min |

## Guarantees and limits

- An acknowledged submission is stored: PostgreSQL commits it before the API replies. Loss of the database's storage is out of scope.
- Execution is at least once, up to the attempt limit. A job may run more than once, even at the same time as a stale worker.
- A stale attempt cannot change job state: every worker write checks job ID, state and attempt number.
- The demo effect is recorded at most once, and exactly once for a SUCCEEDED effect job: the effect insert and completion share one transaction, and `effects.job_id` is the primary key.
- Fencing protects this database only. A handler that calls an outside service must pass the job ID as an idempotency key, and that service must honour it.
- Workers connect directly to PostgreSQL, so they must be trusted and hold database credentials.

## Not done yet

- Measurements (recovery time, throughput, claim latency and queue delay at 1, 2, 4 and 8 workers), recorded with commit, hardware and configuration. The T4 test logs recovery time per run as a starting point (about 4 s with test timings).
- FR14: deploy to AWS.
