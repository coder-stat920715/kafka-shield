package com.kafkashield.consumer.admin;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Committed offset vs log end offset vs lag, per partition, from the Kafka Admin API.
 * "Committed" is what the group has durably acknowledged. It trails the consumer position by the records currently
 * being processed, and it says nothing about business completion unless the application acknowledges only after
 * commit, which this service does.
 */
@Service
public class LagService {

    public record PartitionLag(String topic, int partition, long committedOffset, long logEndOffset, long lag) {
    }

    private static final Logger log = LoggerFactory.getLogger(LagService.class);

    private final AdminClient admin;
    private final String groupId;
    private final MultiGauge lagGauge;

    public LagService(KafkaAdmin kafkaAdmin, MeterRegistry registry,
                      @Value("${spring.kafka.consumer.group-id}") String groupId) {
        this.admin = AdminClient.create(kafkaAdmin.getConfigurationProperties());
        this.groupId = groupId;
        this.lagGauge = MultiGauge.builder("kafkashield.consumer.lag").register(registry);
    }

    public List<PartitionLag> currentLag() {
        try {
            Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
            if (committed.isEmpty()) {
                return List.of();
            }
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            committed.keySet().forEach(tp -> request.put(tp, OffsetSpec.latest()));
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
                    admin.listOffsets(request).all().get(10, TimeUnit.SECONDS);
            List<PartitionLag> out = new ArrayList<>();
            committed.forEach((tp, om) -> {
                long end = ends.get(tp).offset();
                out.add(new PartitionLag(tp.topic(), tp.partition(), om.offset(), end, Math.max(0, end - om.offset())));
            });
            out.sort((a, b) -> a.topic().equals(b.topic()) ? Integer.compare(a.partition(), b.partition())
                    : a.topic().compareTo(b.topic()));
            return out;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while reading lag", e);
        } catch (Exception e) {
            throw new IllegalStateException("Could not read consumer lag: " + e.getMessage(), e);
        }
    }

    @Scheduled(fixedDelay = 10_000, initialDelay = 15_000)
    public void refreshMetrics() {
        try {
            List<MultiGauge.Row<?>> rows = new ArrayList<>();
            for (PartitionLag l : currentLag()) {
                rows.add(MultiGauge.Row.of(
                        Tags.of("topic", l.topic(), "partition", String.valueOf(l.partition())), l.lag()));
            }
            lagGauge.register(rows, true);
        } catch (RuntimeException e) {
            log.warn("Lag refresh failed: {}", e.getMessage());
        }
    }

    @PreDestroy
    void close() {
        admin.close();
    }
}
