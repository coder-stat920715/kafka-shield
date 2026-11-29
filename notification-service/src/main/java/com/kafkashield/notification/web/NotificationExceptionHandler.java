package com.kafkashield.notification.web;

import com.kafkashield.common.dto.ErrorResponse;
import com.kafkashield.common.dto.FieldViolation;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class NotificationExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(NotificationExceptionHandler.class);

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ErrorResponse> notFound(IllegalArgumentException e, HttpServletRequest r) {
        return body(HttpStatus.NOT_FOUND, "NOT_FOUND", e.getMessage(), r, List.of());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ErrorResponse> invalid(MethodArgumentNotValidException e, HttpServletRequest r) {
        List<FieldViolation> v = e.getBindingResult().getFieldErrors().stream()
                .map(f -> new FieldViolation(f.getField(), String.valueOf(f.getDefaultMessage()))).toList();
        return body(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED", "Request validation failed", r, v);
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
