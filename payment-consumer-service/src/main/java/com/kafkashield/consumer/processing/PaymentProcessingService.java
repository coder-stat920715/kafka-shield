package com.kafkashield.consumer.processing;

import com.kafkashield.common.events.PaymentEventV1;
import com.kafkashield.common.events.ProcessingStatus;
import com.kafkashield.common.events.TrackingEventV1;
import com.kafkashield.consumer.audit.AuditOutboxRepository;
import com.kafkashield.consumer.config.ConsumerProperties;
import java.time.Clock;
import java.time.Instant;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * The business transaction: inbox claim, ledger movement, inbox SUCCESS and audit row commit together or not at all.
 * The Kafka offset is acknowledged by the caller only after this method returns.
 */
@Service
public class PaymentProcessingService {

    public enum Result { PROCESSED, DUPLICATE }

    private final InboxRepository inbox;
    private final LedgerRepository ledger;
    private final AuditOutboxRepository audit;
    private final ConsumerProperties props;
    private final Clock clock;

    public PaymentProcessingService(InboxRepository inbox, LedgerRepository ledger, AuditOutboxRepository audit,
                                    ConsumerProperties props, Clock clock) {
        this.inbox = inbox;
        this.ledger = ledger;
        this.audit = audit;
        this.props = props;
        this.clock = clock;
    }

    @Transactional
    public Result process(PaymentEventV1 event, ProcessingContext ctx) {
        Instant start = clock.instant();
        if (!inbox.claim(event.eventId(), event.paymentId(), ctx)) {
            return Result.DUPLICATE;
        }
        ledger.apply(event, props.initialBalance());
        boolean replayed = ctx.replayCount() > 0;
        inbox.markSuccess(event.eventId(), replayed);
        Instant end = clock.instant();
        audit.insert(new TrackingEventV1(event.eventId(), event.paymentId(), ctx.correlationId(), ctx.traceId(),
                ctx.topic(), ctx.partition(), ctx.offset(), ctx.consumerGroup(),
                replayed ? ProcessingStatus.REPLAYED : ProcessingStatus.SUCCESS,
                ctx.retryAttempt(), null, null, ctx.producerTimestamp(), ctx.consumerTimestamp(), start, end, end,
                null, null, null, null, null));
        return Result.PROCESSED;
    }
}
