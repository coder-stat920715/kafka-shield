package com.kafkashield.consumer.listener;

import com.kafkashield.consumer.processing.Outcome;
import com.kafkashield.consumer.processing.PaymentEventProcessor;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Batch mode (kafkashield.consumer.mode=batch). Each record is still processed in its own transaction, so a bad
 * record never rolls back its neighbours. The batch is acknowledged only when every record is done; if record i
 * cannot be completed or routed, records before i are committed and i onward are redelivered.
 */
@Component
@ConditionalOnProperty(name = "kafkashield.consumer.mode", havingValue = "batch")
public class BatchPaymentEventListener {

    private final PaymentEventProcessor processor;

    public BatchPaymentEventListener(PaymentEventProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(id = "payment-batch-listener", topics = "${kafkashield.consumer.main-topic}",
            containerFactory = "batchFactory")
    public void onBatch(List<ConsumerRecord<String, byte[]>> records, Acknowledgment ack) {
        for (int i = 0; i < records.size(); i++) {
            Outcome outcome = processor.process(records.get(i));
            if (!outcome.done()) {
                ack.nack(i, outcome.delay());
                return;
            }
        }
        ack.acknowledge();
    }
}
