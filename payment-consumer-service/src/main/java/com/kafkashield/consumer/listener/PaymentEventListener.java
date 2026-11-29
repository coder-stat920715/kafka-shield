package com.kafkashield.consumer.listener;

import com.kafkashield.consumer.processing.Outcome;
import com.kafkashield.consumer.processing.PaymentEventProcessor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/** Record-by-record mode (default). Acknowledges only after processing or confirmed failure routing. */
@Component
@ConditionalOnProperty(name = "kafkashield.consumer.mode", havingValue = "record", matchIfMissing = true)
public class PaymentEventListener {

    private final PaymentEventProcessor processor;

    public PaymentEventListener(PaymentEventProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(id = "payment-record-listener", topics = "${kafkashield.consumer.main-topic}",
            containerFactory = "recordFactory")
    public void onRecord(ConsumerRecord<String, byte[]> record, Acknowledgment ack) {
        Outcome outcome = processor.process(record);
        if (outcome.done()) {
            ack.acknowledge();
        } else {
            ack.nack(outcome.delay());
        }
    }
}
