package com.kafkashield.consumer.listener;

import com.kafkashield.consumer.processing.Outcome;
import com.kafkashield.consumer.processing.PaymentEventProcessor;
import java.time.Duration;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Consumes the retry topics. A record that is not yet due is nacked for the remaining delay (at most 30s with the
 * default tiers, well below max.poll.interval.ms), so the delay only ever blocks this dedicated container.
 * Retry topics do NOT preserve ordering relative to the main topic (see ADR-003).
 */
@Component
public class RetryEventListener {

    private static final Duration MAX_SLEEP = Duration.ofSeconds(30);

    private final PaymentEventProcessor processor;

    public RetryEventListener(PaymentEventProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(id = "payment-retry-listener", topics = "#{'${kafkashield.consumer.retry-topics}'.split(',')}",
            containerFactory = "retryFactory")
    public void onRetry(ConsumerRecord<String, byte[]> record, Acknowledgment ack) {
        Duration wait = processor.waitUntilDue(record);
        if (!wait.isZero()) {
            ack.nack(wait.compareTo(MAX_SLEEP) > 0 ? MAX_SLEEP : wait);
            return;
        }
        Outcome outcome = processor.process(record);
        if (outcome.done()) {
            ack.acknowledge();
        } else {
            ack.nack(outcome.delay());
        }
    }
}
