package com.kafkashield.consumer.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Tracks partition assignment and revocation (visible in logs and as metrics). */
@Component
public class RebalanceListener implements ConsumerRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(RebalanceListener.class);

    private final AtomicInteger assigned = new AtomicInteger();
    private final Counter revocations;
    private final Counter assignments;

    public RebalanceListener(MeterRegistry registry) {
        Gauge.builder("kafkashield.consumer.assigned.partitions", assigned, AtomicInteger::get).register(registry);
        this.revocations = Counter.builder("kafkashield.consumer.rebalance.revocations").register(registry);
        this.assignments = Counter.builder("kafkashield.consumer.rebalance.assignments").register(registry);
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        assigned.addAndGet(-partitions.size());
        revocations.increment();
        log.info("Partitions revoked: {}", partitions);
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        assigned.addAndGet(partitions.size());
        assignments.increment();
        log.info("Partitions assigned: {}", partitions);
    }

    @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
        assigned.addAndGet(-partitions.size());
        log.warn("Partitions lost: {}", partitions);
    }
}
