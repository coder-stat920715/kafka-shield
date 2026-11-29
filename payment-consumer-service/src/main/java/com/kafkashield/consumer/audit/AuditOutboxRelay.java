package com.kafkashield.consumer.audit;

import com.kafkashield.consumer.config.ConsumerProperties;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Publishes audit_outbox rows to payment-audit-events asynchronously, away from the business transaction. */
@Component
@ConditionalOnProperty(name = "kafkashield.consumer.audit-relay-enabled", havingValue = "true", matchIfMissing = true)
public class AuditOutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(AuditOutboxRelay.class);

    private final AuditOutboxRepository repository;
    private final KafkaTemplate<String, byte[]> kafka;
    private final TransactionTemplate tx;
    private final ConsumerProperties props;

    public AuditOutboxRelay(AuditOutboxRepository repository, KafkaTemplate<String, byte[]> kafka,
                            TransactionTemplate tx, ConsumerProperties props) {
        this.repository = repository;
        this.kafka = kafka;
        this.tx = tx;
        this.props = props;
    }

    @Scheduled(fixedDelayString = "${kafkashield.consumer.audit-poll-interval-ms}")
    public void poll() {
        try {
            publishBatch();
        } catch (RuntimeException e) {
            log.warn("Audit relay poll failed: {}", e.toString());
        }
    }

    public int publishBatch() {
        Integer sent = tx.execute(status -> {
            List<AuditOutboxRepository.Pending> rows = repository.lockPending(props.auditBatchSize());
            if (rows.isEmpty()) {
                return 0;
            }
            List<CompletableFuture<SendResult<String, byte[]>>> futures = new ArrayList<>();
            for (AuditOutboxRepository.Pending row : rows) {
                futures.add(kafka.send(props.auditTopic(), row.eventId().toString(),
                        row.payload().getBytes(StandardCharsets.UTF_8)));
            }
            List<AuditOutboxRepository.Pending> ok = new ArrayList<>();
            for (int i = 0; i < rows.size(); i++) {
                try {
                    futures.get(i).get(props.publishTimeoutMs(), TimeUnit.MILLISECONDS);
                    ok.add(rows.get(i));
                } catch (Exception e) {
                    if (e instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    log.warn("Audit publish failed for row {}: {}", rows.get(i).id(), e.toString());
                }
            }
            repository.markPublished(ok);
            return ok.size();
        });
        return sent == null ? 0 : sent;
    }
}
