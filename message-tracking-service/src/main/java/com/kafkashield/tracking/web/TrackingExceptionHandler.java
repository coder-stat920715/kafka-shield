package com.kafkashield.tracking.web;

import com.kafkashield.common.dto.ErrorResponse;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice
public class TrackingExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(TrackingExceptionHandler.class);

    @ExceptionHandler(MessageNotFoundException.class)
    public ResponseEntity<ErrorResponse> notFound(MessageNotFoundException e, HttpServletRequest r) {
        return body(HttpStatus.NOT_FOUND, "NOT_FOUND", e.getMessage(), r);
    }

    @ExceptionHandler({IllegalArgumentException.class, MethodArgumentTypeMismatchException.class})
    public ResponseEntity<ErrorResponse> badRequest(Exception e, HttpServletRequest r) {
        String msg = e instanceof IllegalArgumentException ? e.getMessage() : "Invalid request parameter";
        return body(HttpStatus.BAD_REQUEST, "BAD_REQUEST", msg, r);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> unexpected(Exception e, HttpServletRequest r) {
        log.error("Unhandled error for {}", r.getRequestURI(), e);
        return body(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", "Unexpected error", r);
    }

    private static ResponseEntity<ErrorResponse> body(HttpStatus s, String code, String msg, HttpServletRequest r) {
        return ResponseEntity.status(s).body(new ErrorResponse(java.time.Instant.now(), s.value(), code, msg,
                r.getRequestURI(), null, List.of()));
    }
}
