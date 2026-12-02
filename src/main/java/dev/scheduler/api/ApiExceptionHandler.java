package dev.scheduler.api;

import dev.scheduler.job.Exceptions;
import dev.scheduler.job.Exceptions.IdempotencyConflict;
import dev.scheduler.job.Exceptions.InvalidJob;
import dev.scheduler.job.Exceptions.JobNotFound;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Maps domain errors to RFC 9457 problem responses. Spring handles malformed JSON and missing headers (400). */
@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(InvalidJob.class)
    ProblemDetail invalid(InvalidJob e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler(JobNotFound.class)
    ProblemDetail notFound(JobNotFound e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(Exceptions.JobNotDead.class)
    ProblemDetail notDead(Exceptions.JobNotDead e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(IdempotencyConflict.class)
    ProblemDetail conflict(IdempotencyConflict e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }
}
