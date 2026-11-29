package com.kafkashield.producer.web;

import com.kafkashield.common.dto.ErrorResponse;
import com.kafkashield.common.dto.FieldViolation;
import com.kafkashield.common.observability.MdcKeys;
import com.kafkashield.producer.domain.IdempotencyConflictException;
import com.kafkashield.producer.domain.JobNotFoundException;
import com.kafkashield.producer.domain.PaymentNotFoundException;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ErrorResponse> validation(MethodArgumentNotValidException e, HttpServletRequest req) {
        List<FieldViolation> violations = new ArrayList<>();
        e.getBindingResult().getFieldErrors().forEach(f ->
                violations.add(new FieldViolation(f.getField(), String.valueOf(f.getDefaultMessage()))));
        e.getBindingResult().getGlobalErrors().forEach(g ->
                violations.add(new FieldViolation(g.getObjectName(), String.valueOf(g.getDefaultMessage()))));
        return build(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED", "Request validation failed", req, violations);
    }

    @ExceptionHandler({HttpMessageNotReadableException.class, MissingRequestHeaderException.class,
            MethodArgumentTypeMismatchException.class, IllegalArgumentException.class})
    public ResponseEntity<ErrorResponse> badRequest(Exception e, HttpServletRequest req) {
        return build(HttpStatus.BAD_REQUEST, "BAD_REQUEST", safeMessage(e), req, List.of());
    }

    @ExceptionHandler({PaymentNotFoundException.class, JobNotFoundException.class})
    public ResponseEntity<ErrorResponse> notFound(RuntimeException e, HttpServletRequest req) {
        return build(HttpStatus.NOT_FOUND, "NOT_FOUND", e.getMessage(), req, List.of());
    }

    @ExceptionHandler(IdempotencyConflictException.class)
    public ResponseEntity<ErrorResponse> conflict(IdempotencyConflictException e, HttpServletRequest req) {
        return build(HttpStatus.CONFLICT, "IDEMPOTENCY_KEY_REUSED", e.getMessage(), req, List.of());
    }

    @ExceptionHandler(TaskRejectedException.class)
    public ResponseEntity<ErrorResponse> busy(TaskRejectedException e, HttpServletRequest req) {
        return build(HttpStatus.TOO_MANY_REQUESTS, "BULK_QUEUE_FULL", "Too many bulk jobs queued, retry later", req, List.of());
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> unexpected(Exception e, HttpServletRequest req) {
        log.error("Unhandled error for {} {}", req.getMethod(), req.getRequestURI(), e);
        return build(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", "Unexpected error", req, List.of());
    }

    private static String safeMessage(Exception e) {
        // Do not echo parser internals (they can contain request content).
        return e instanceof HttpMessageNotReadableException ? "Malformed request body" : String.valueOf(e.getMessage());
    }

    private static ResponseEntity<ErrorResponse> build(HttpStatus status, String code, String message,
                                                       HttpServletRequest req, List<FieldViolation> violations) {
        ErrorResponse body = new ErrorResponse(java.time.Instant.now(), status.value(), code, message,
                req.getRequestURI(), MDC.get(MdcKeys.CORRELATION_ID), violations);
        return ResponseEntity.status(status).body(body);
    }
}
