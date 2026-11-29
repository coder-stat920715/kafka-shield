package com.kafkashield.consumer.processing;

import com.kafkashield.common.events.ProcessingStatus;
import com.kafkashield.common.events.TrackingEventV1;
import com.kafkashield.consumer.audit.AuditOutboxRepository;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Persists failure state (inbox status plus audit row) in its own transaction. Best effort: the retry/DLT publish
 * has already been confirmed when this runs, so a failure here loses only operational detail, never the message.
 */
@Component
public class FailureRecorder {

    private static final Logger log = LoggerFactory.getLogger(FailureRecorder.class);

    private final InboxRepository inbox;
    private final AuditOutboxRepository audit;
    private final TransactionTemplate tx;
    private final Clock clock;

    public FailureRecorder(InboxRepository inbox, AuditOutboxRepository audit, TransactionTemplate tx, Clock clock) {
        this.inbox = inbox;
        this.audit = audit;
        this.tx = tx;
        this.clock = clock;
    }

    public void record(UUID eventId, UUID paymentId, ProcessingContext ctx, ProcessingStatus status,
                       FailureClass failureClass, Throwable error, String retryTopic, String maskedMessage) {
        try {
            Instant now = clock.instant();
            tx.executeWithoutResult(s -> {
                inbox.recordFailure(eventId, paymentId, ctx, status, maskedMessage);
                audit.insert(new TrackingEventV1(eventId, paymentId, ctx.correlationId(), ctx.traceId(), ctx.topic(),
                        ctx.partition(), ctx.offset(), ctx.consumerGroup(), status, ctx.retryAttempt(),
                        error.getClass().getName(), maskedMessage, ctx.producerTimestamp(), ctx.consumerTimestamp(),
                        null, now, now, retryTopic, failureClass.name(), null, null, null));
            });
        } catch (RuntimeException e) {
            log.warn("Could not record failure state for event {}: {}", eventId, e.toString());
        }
    }
}
