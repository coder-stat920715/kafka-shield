package com.kafkashield.producer.service;

import com.kafkashield.producer.outbox.OutboxRepository;
import com.kafkashield.producer.web.dto.ProducerMetricsResponse;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Service;

@Service
public class ProducerMetricsService {

    private final MeterRegistry registry;
    private final OutboxRepository outbox;

    public ProducerMetricsService(MeterRegistry registry, OutboxRepository outbox) {
        this.registry = registry;
        this.outbox = outbox;
        Gauge.builder("kafkashield.outbox.pending", outbox, o -> o.pendingStats().pending()).register(registry);
        Gauge.builder("kafkashield.outbox.oldest.pending.age.seconds", outbox,
                o -> o.pendingStats().oldestAgeSeconds()).register(registry);
    }

    public ProducerMetricsResponse snapshot() {
        OutboxRepository.PendingStats stats = outbox.pendingStats();
        return new ProducerMetricsResponse(
                registry.counter("kafkashield.outbox.published").count(),
                registry.counter("kafkashield.outbox.publish.failures").count(),
                stats.pending(),
                stats.oldestAgeSeconds());
    }
}
