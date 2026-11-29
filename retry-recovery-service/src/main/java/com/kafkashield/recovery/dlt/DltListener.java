package com.kafkashield.recovery.dlt;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.common.events.EventHeaders;
import com.kafkashield.recovery.config.RecoveryProperties;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/** Registers every DLT record in the database. Acknowledges only after the row is committed. */
@Component
public class DltListener {

    private static final Logger log = LoggerFactory.getLogger(DltListener.class);

    private final DltRepository repository;
    private final RecoveryProperties props;

    public DltListener(DltRepository repository, RecoveryProperties props, ObjectMapper unused) {
        this.repository = repository;
        this.props = props;
    }

    @KafkaListener(id = "dlt-listener", topics = "${kafkashield.recovery.dlt-topic}", containerFactory = "dltFactory")
    public void onDlt(ConsumerRecord<String, byte[]> record, Acknowledgment ack) {
        try {
            Map<String, String> headers = new LinkedHashMap<>();
            for (Header h : record.headers()) {
                headers.put(h.key(), new String(h.value(), StandardCharsets.UTF_8));
            }
            if (record.key() != null) {
                headers.put("x-record-key", record.key());
            }
            UUID eventId = uuid(headers.get(EventHeaders.EVENT_ID), UUID.nameUUIDFromBytes(
                    (record.topic() + "/" + record.partition() + "/" + record.offset()).getBytes(StandardCharsets.UTF_8)));
            DltRecord r = new DltRecord(UUID.randomUUID(), eventId, uuid(headers.get(EventHeaders.PAYMENT_ID), null),
                    "DLT", headers.getOrDefault(EventHeaders.ORIGINAL_TOPIC, "unknown"),
                    intValue(headers.get(EventHeaders.ORIGINAL_PARTITION)),
                    longValue(headers.get(EventHeaders.ORIGINAL_OFFSET)), record.topic(), record.partition(),
                    record.offset(), headers.getOrDefault(EventHeaders.FAILURE_TYPE, "PERMANENT"),
                    headers.get(EventHeaders.EXCEPTION_CLASS), headers.get(EventHeaders.EXCEPTION_MESSAGE),
                    intValue(headers.get(EventHeaders.REPLAY_COUNT)), null, null);
            boolean created = repository.insertIfAbsent(r, record.value(), headers);
            log.info("DLT record for event {} {}", eventId, created ? "registered" : "already registered");
            ack.acknowledge();
        } catch (RuntimeException e) {
            // Database unavailable: keep the DLT record unacknowledged and read it again shortly.
            log.warn("Could not register DLT record at {}-{}@{}: {}", record.topic(), record.partition(),
                    record.offset(), e.toString());
            ack.nack(Duration.ofMillis(props.infraBackoffMs()));
        }
    }

    private static UUID uuid(String v, UUID fallback) {
        try {
            return v == null ? fallback : UUID.fromString(v);
        } catch (IllegalArgumentException e) {
            return fallback;
        }
    }

    private static int intValue(String v) {
        try {
            return v == null ? 0 : Integer.parseInt(v);
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static long longValue(String v) {
        try {
            return v == null ? 0L : Long.parseLong(v);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }
}
