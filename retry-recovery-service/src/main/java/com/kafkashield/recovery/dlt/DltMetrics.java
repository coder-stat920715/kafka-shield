package com.kafkashield.recovery.dlt;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/** Open DLT size is the signal behind the DLT alert and dashboard. Evaluated at scrape time. */
@Component
public class DltMetrics {

    public DltMetrics(DltRepository repository, MeterRegistry registry) {
        Gauge.builder("kafkashield.dlt.records.open", repository, r -> safe(() -> r.countByStatus("DLT")))
                .register(registry);
        Gauge.builder("kafkashield.dlt.records.replay.pending", repository,
                r -> safe(() -> r.countByStatus("REPLAY_PENDING"))).register(registry);
    }

    private static double safe(java.util.function.LongSupplier s) {
        try {
            return s.getAsLong();
        } catch (RuntimeException e) {
            return Double.NaN;
        }
    }
}
