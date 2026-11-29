package com.kafkashield.recovery.web;

import com.kafkashield.common.dto.ErrorResponse;
import com.kafkashield.common.dto.FieldViolation;
import com.kafkashield.recovery.replay.ReplayExceptions;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice
public class RecoveryExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(RecoveryExceptionHandler.class);

    @ExceptionHandler(ReplayExceptions.NotFound.class)
    public ResponseEntity<ErrorResponse> notFound(ReplayExceptions.NotFound e, HttpServletRequest r) {
        return body(HttpStatus.NOT_FOUND, "NOT_FOUND", e.getMessage(), r, List.of());
    }

    @ExceptionHandler(ReplayExceptions.Rejected.class)
    public ResponseEntity<ErrorResponse> rejected(ReplayExceptions.Rejected e, HttpServletRequest r) {
        return body(HttpStatus.CONFLICT, "REPLAY_REJECTED", e.getMessage(), r, List.of());
    }

    @ExceptionHandler(ReplayExceptions.PublishFailed.class)
    public ResponseEntity<ErrorResponse> publishFailed(ReplayExceptions.PublishFailed e, HttpServletRequest r) {
        log.error("Replay publish failed", e);
        return body(HttpStatus.BAD_GATEWAY, "REPLAY_PUBLISH_FAILED", e.getMessage(), r, List.of());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ErrorResponse> invalid(MethodArgumentNotValidException e, HttpServletRequest r) {
        List<FieldViolation> v = e.getBindingResult().getFieldErrors().stream()
                .map(f -> new FieldViolation(f.getField(), String.valueOf(f.getDefaultMessage()))).toList();
        return body(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED", "Request validation failed", r, v);
    }

    @ExceptionHandler({HttpMessageNotReadableException.class, MethodArgumentTypeMismatchException.class})
    public ResponseEntity<ErrorResponse> badRequest(Exception e, HttpServletRequest r) {
        return body(HttpStatus.BAD_REQUEST, "BAD_REQUEST", "Malformed request", r, List.of());
    }

    @ExceptionHandler(AccessDeniedException.class)
    public ResponseEntity<ErrorResponse> denied(AccessDeniedException e, HttpServletRequest r) {
        return body(HttpStatus.FORBIDDEN, "FORBIDDEN", "Access denied", r, List.of());
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> unexpected(Exception e, HttpServletRequest r) {
        log.error("Unhandled error for {}", r.getRequestURI(), e);
        return body(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", "Unexpected error", r, List.of());
    }

    private static ResponseEntity<ErrorResponse> body(HttpStatus s, String code, String msg, HttpServletRequest r,
                                                      List<FieldViolation> v) {
        return ResponseEntity.status(s).body(new ErrorResponse(java.time.Instant.now(), s.value(), code, msg,
                r.getRequestURI(), null, v));
    }
}
