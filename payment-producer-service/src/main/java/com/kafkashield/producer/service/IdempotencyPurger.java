package com.kafkashield.producer.service;

import com.kafkashield.producer.domain.IdempotencyRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Retention: expired idempotency keys are removed hourly. */
@Component
public class IdempotencyPurger {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyPurger.class);

    private final IdempotencyRepository repository;

    public IdempotencyPurger(IdempotencyRepository repository) {
        this.repository = repository;
    }

    @Scheduled(fixedDelay = 3_600_000, initialDelay = 60_000)
    public void purge() {
        try {
            int removed = repository.purgeExpired();
            if (removed > 0) {
                log.info("Purged {} expired idempotency keys", removed);
            }
        } catch (RuntimeException e) {
            log.warn("Idempotency purge failed: {}", e.toString());
        }
    }
}
