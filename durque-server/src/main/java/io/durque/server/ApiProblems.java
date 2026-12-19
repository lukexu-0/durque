package io.durque.server;

import io.durque.DurqueException;
import io.durque.IdempotencyConflictException;
import java.sql.SQLException;
import java.util.NoSuchElementException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

@RestControllerAdvice
final class ApiProblems extends ResponseEntityExceptionHandler {
    @Override
    protected ResponseEntity<Object> handleHttpMessageNotReadable(
            HttpMessageNotReadableException failure,
            HttpHeaders headers,
            HttpStatusCode status,
            WebRequest request) {
        String detail = "Expected a JSON object with all required fields and valid types.";
        return handleExceptionInternal(
                failure,
                ProblemDetail.forStatusAndDetail(status, detail),
                headers,
                status,
                request);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ProblemDetail invalid() {
        return ProblemDetail.forStatusAndDetail(
                HttpStatus.BAD_REQUEST, "Invalid request parameters");
    }

    @ExceptionHandler(NoSuchElementException.class)
    ProblemDetail missing() {
        // Identical response for nonexistent and out-of-scope resources.
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, "Resource not found");
    }

    @ExceptionHandler(IdempotencyConflictException.class)
    ProblemDetail conflict() {
        return ProblemDetail.forStatusAndDetail(
                HttpStatus.CONFLICT, "This key identifies a different request");
    }

    @ExceptionHandler(DurqueException.class)
    ProblemDetail unavailable(DurqueException failure) {
        // A driver exception can include a row, a constraint value or the query itself.
        String state =
                failure.getCause() instanceof SQLException sql ? sql.getSQLState() : "unknown";
        logger.error("Workflow store operation failed (SQLSTATE " + state + ")");
        return ProblemDetail.forStatusAndDetail(
                HttpStatus.SERVICE_UNAVAILABLE,
                "The workflow store could not confirm this operation. Retry with the same request key.");
    }
}
