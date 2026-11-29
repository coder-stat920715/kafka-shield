package com.kafkashield.tracking.ingest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.common.events.TrackingEventV1;
import com.kafkashield.tracking.config.TrackingProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Tracking is operational data, not business data: an unparseable audit record is counted and skipped so it can
 * never block the pipeline, but a database failure leaves the batch unacknowledged and it is read again.
 */
@Component
public class AuditEventListener {

    private static final Logger log = LoggerFactory.getLogger(AuditEventListener.class);

    private final ObjectMapper mapper;
    private final TrackingWriter writer;
    private final TrackingProperties props;
    private final Counter applied;
    private final Counter skipped;

    public AuditEventListener(ObjectMapper mapper, TrackingWriter writer, TrackingProperties props, MeterRegistry registry) {
        this.mapper = mapper;
        this.writer = writer;
        this.props = props;
        this.applied = Counter.builder("kafkashield.tracking.events.applied").register(registry);
        this.skipped = Counter.builder("kafkashield.tracking.events.skipped").register(registry);
    }

    @KafkaListener(id = "audit-listener", topics = "${kafkashield.tracking.audit-topic}",
            containerFactory = "auditBatchFactory")
    public void onBatch(List<ConsumerRecord<String, byte[]>> records, Acknowledgment ack) {
        List<TrackingEventV1> events = new ArrayList<>(records.size());
        for (ConsumerRecord<String, byte[]> r : records) {
            try {
                events.add(TrackingWriter.parse(mapper, r.value()));
            } catch (Exception e) {
                skipped.increment();
                log.warn("Skipping unparseable audit record {}-{}@{}: {}", r.topic(), r.partition(), r.offset(),
                        e.getClass().getSimpleName());
            }
        }
        try {
            writer.writeBatch(events);
            applied.increment(events.size());
            ack.acknowledge();
        } catch (RuntimeException e) {
            log.warn("Tracking write failed, batch will be re-read: {}", e.toString());
            ack.nack(0, Duration.ofMillis(props.infraBackoffMs()));
        }
    }
}
