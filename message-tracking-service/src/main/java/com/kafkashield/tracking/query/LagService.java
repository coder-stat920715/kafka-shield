package com.kafkashield.tracking.query;

import com.kafkashield.tracking.config.TrackingProperties;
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
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

/** Committed offset, log end offset and lag per partition for the monitored consumer groups. */
@Service
public class LagService {

    public record PartitionLag(String group, String topic, int partition, long committedOffset, long logEndOffset, long lag) {
    }

    private final AdminClient admin;
    private final List<String> groups;

    public LagService(KafkaAdmin kafkaAdmin, TrackingProperties props) {
        this.admin = AdminClient.create(kafkaAdmin.getConfigurationProperties());
        this.groups = props.monitoredGroups();
    }

    public List<PartitionLag> lag() {
        List<PartitionLag> out = new ArrayList<>();
        try {
            for (String group : groups) {
                Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(group)
                        .partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
                if (committed.isEmpty()) {
                    continue;
                }
                Map<TopicPartition, OffsetSpec> req = new HashMap<>();
                committed.keySet().forEach(tp -> req.put(tp, OffsetSpec.latest()));
                Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
                        admin.listOffsets(req).all().get(10, TimeUnit.SECONDS);
                committed.forEach((tp, om) -> {
                    long end = ends.get(tp).offset();
                    out.add(new PartitionLag(group, tp.topic(), tp.partition(), om.offset(), end,
                            Math.max(0, end - om.offset())));
                });
            }
            return out;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while reading lag", e);
        } catch (Exception e) {
            throw new IllegalStateException("Could not read consumer lag: " + e.getMessage(), e);
        }
    }

    @PreDestroy
    void close() {
        admin.close();
    }
}
