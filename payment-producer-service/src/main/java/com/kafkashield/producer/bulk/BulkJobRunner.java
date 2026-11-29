package com.kafkashield.producer.bulk;

import com.kafkashield.producer.config.ProducerProperties;
import com.kafkashield.producer.outbox.OutboxMessage;
import com.kafkashield.producer.outbox.OutboxRepository;
import com.kafkashield.producer.outbox.PaymentEventFactory;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Generates synthetic payments in chunks, each chunk in its own transaction (payments + outbox rows).
 * The HTTP request returns immediately; the outbox relay publishes the events afterwards.
 */
@Component
public class BulkJobRunner {

    private static final Logger log = LoggerFactory.getLogger(BulkJobRunner.class);
    private static final String PAYMENT_INSERT =
            "INSERT INTO payment(payment_id, payer_account_id, payee_account_id, amount, currency, "
                    + "correlation_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final OutboxRepository outbox;
    private final BulkRepository jobs;
    private final PaymentEventFactory eventFactory;
    private final ProducerProperties properties;
    private final Clock clock;

    public BulkJobRunner(JdbcTemplate jdbc, TransactionTemplate tx, OutboxRepository outbox, BulkRepository jobs,
                         PaymentEventFactory eventFactory, ProducerProperties properties, Clock clock) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.outbox = outbox;
        this.jobs = jobs;
        this.eventFactory = eventFactory;
        this.properties = properties;
        this.clock = clock;
    }

    @Async("bulkExecutor")
    public void run(UUID jobId, int count, int accountPoolSize) {
        String correlationId = "bulk-" + jobId;
        int done = 0;
        try {
            while (done < count) {
                int n = Math.min(properties.bulkChunkSize(), count - done);
                List<Object[]> paymentRows = new ArrayList<>(n);
                List<OutboxMessage> messages = new ArrayList<>(n);
                Instant now = clock.instant();
                for (int i = 0; i < n; i++) {
                    ThreadLocalRandom rnd = ThreadLocalRandom.current();
                    int payer = rnd.nextInt(accountPoolSize);
                    int payee = (payer + 1 + rnd.nextInt(accountPoolSize - 1)) % accountPoolSize;
                    String payerId = String.format("ACC-%06d", payer);
                    String payeeId = String.format("ACC-%06d", payee);
                    BigDecimal amount = BigDecimal.valueOf(rnd.nextLong(100, 100_000), 2);
                    UUID paymentId = UUID.randomUUID();
                    paymentRows.add(new Object[] {paymentId, payerId, payeeId, amount, "USD", correlationId,
                            Timestamp.from(now), Timestamp.from(now)});
                    messages.add(eventFactory.create(UUID.randomUUID(), paymentId, payerId, payeeId, amount, "USD",
                            now, correlationId));
                }
                tx.executeWithoutResult(status -> {
                    jdbc.batchUpdate(PAYMENT_INSERT, paymentRows);
                    outbox.insertBatch(messages);
                });
                done += n;
                jobs.updateProgress(jobId, done);
            }
            jobs.complete(jobId);
            log.info("Bulk job {} completed: {} payments generated", jobId, count);
        } catch (RuntimeException e) {
            log.error("Bulk job {} failed after {} payments", jobId, done, e);
            jobs.fail(jobId, e.toString());
        }
    }
}
