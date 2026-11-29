package com.kafkashield.consumer.processing;

import com.kafkashield.common.events.EventHeaders;
import com.kafkashield.common.events.ProcessingStatus;
import com.kafkashield.common.observability.SensitiveDataMasker;
import com.kafkashield.consumer.config.ConsumerProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Routes a failed record to the next retry topic or to the DLT. The publish is synchronous and confirmed; if it
 * cannot be confirmed a RoutingFailedException is thrown and the caller must not acknowledge the source record.
 */
@Component
public class FailureHandler {

    private static final Logger log = LoggerFactory.getLogger(FailureHandler.class);

    private final KafkaTemplate<String, byte[]> kafka;
    private final ConsumerProperties props;
    private final FailureRecorder recorder;
    private final Clock clock;
    private final Counter retried;
    private final Counter deadLettered;

    public FailureHandler(KafkaTemplate<String, byte[]> kafka, ConsumerProperties props, FailureRecorder recorder,
                          Clock clock, MeterRegistry registry) {
        this.kafka = kafka;
        this.props = props;
        this.recorder = recorder;
        this.clock = clock;
        this.retried = Counter.builder("kafkashield.consumer.retry").register(registry);
        this.deadLettered = Counter.builder("kafkashield.consumer.dlt").register(registry);
    }

    public void route(ConsumerRecord<String, byte[]> record, ProcessingContext ctx, Throwable error,
                      FailureClass failureClass) {
        int current = ctx.retryAttempt();
        boolean toDlt = failureClass == FailureClass.PERMANENT || current >= props.retryTopics().size();
        String target = toDlt ? props.dltTopic() : props.retryTopics().get(current);

        UUID eventId = eventId(record);
        UUID paymentId = uuidHeader(record, EventHeaders.PAYMENT_ID, eventId);
        String message = mask(error);

        ProducerRecord<String, byte[]> out = new ProducerRecord<>(target, null, record.key(), record.value());
        copyHeaders(record, out, eventId);
        set(out, EventHeaders.FAILURE_TYPE, failureClass.name());
        if (toDlt) {
            set(out, EventHeaders.EXCEPTION_CLASS, error.getClass().getName());
            set(out, EventHeaders.EXCEPTION_MESSAGE, message);
        } else {
            set(out, EventHeaders.RETRY_ATTEMPT, String.valueOf(current + 1));
            set(out, EventHeaders.RETRY_NOT_BEFORE,
                    String.valueOf(clock.millis() + props.retryDelaysMs().get(current)));
        }

        try {
            kafka.send(out).get(props.publishTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new RoutingFailedException("Could not publish event " + eventId + " to " + target, e);
        }

        if (toDlt) {
            deadLettered.increment();
            log.warn("Event {} sent to DLT {} ({}: {})", eventId, target, failureClass, message);
        } else {
            retried.increment();
            log.info("Event {} sent to {} (attempt {})", eventId, target, current + 1);
        }
        recorder.record(eventId, paymentId, ctx, toDlt ? ProcessingStatus.DLT : ProcessingStatus.RETRY_PENDING,
                failureClass, error, toDlt ? null : target, message);
    }

    public static UUID eventId(ConsumerRecord<String, byte[]> record) {
        return uuidHeader(record, EventHeaders.EVENT_ID, UUID.nameUUIDFromBytes(
                (record.topic() + "/" + record.partition() + "/" + record.offset()).getBytes(StandardCharsets.UTF_8)));
    }

    private static UUID uuidHeader(ConsumerRecord<String, byte[]> record, String name, UUID fallback) {
        Header h = record.headers().lastHeader(name);
        if (h == null) {
            return fallback;
        }
        try {
            return UUID.fromString(new String(h.value(), StandardCharsets.UTF_8));
        } catch (IllegalArgumentException e) {
            return fallback;
        }
    }

    /** Copies all headers, adds lineage once, and drops headers this handler rewrites. */
    private static void copyHeaders(ConsumerRecord<String, byte[]> in, ProducerRecord<String, byte[]> out, UUID eventId) {
        for (Header h : in.headers()) {
            String k = h.key();
            if (k.equals(EventHeaders.RETRY_ATTEMPT) || k.equals(EventHeaders.RETRY_NOT_BEFORE)
                    || k.equals(EventHeaders.FAILURE_TYPE) || k.equals(EventHeaders.EXCEPTION_CLASS)
                    || k.equals(EventHeaders.EXCEPTION_MESSAGE)) {
                continue;
            }
            out.headers().add(new RecordHeader(k, h.value()));
        }
        if (in.headers().lastHeader(EventHeaders.EVENT_ID) == null) {
            // Malformed or header-less record: give it a stable identity so it stays traceable.
            set(out, EventHeaders.EVENT_ID, eventId.toString());
            set(out, EventHeaders.EVENT_ID_SYNTHETIC, "true");
        }
        if (in.headers().lastHeader(EventHeaders.ORIGINAL_TOPIC) == null) {
            set(out, EventHeaders.ORIGINAL_TOPIC, in.topic());
            set(out, EventHeaders.ORIGINAL_PARTITION, String.valueOf(in.partition()));
            set(out, EventHeaders.ORIGINAL_OFFSET, String.valueOf(in.offset()));
        }
    }

    private static void set(ProducerRecord<String, byte[]> r, String key, String value) {
        r.headers().remove(key);
        r.headers().add(new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8)));
    }

    private static String mask(Throwable error) {
        String m = error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage();
        m = SensitiveDataMasker.maskCardNumbers(m);
        return m.length() <= 500 ? m : m.substring(0, 500);
    }
}
