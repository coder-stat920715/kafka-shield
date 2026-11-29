package com.kafkashield.consumer.config;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.Connection;
import javax.sql.DataSource;
import org.springframework.stereotype.Component;

/** kafkashield.db.up is 1 when a connection can be obtained and validated, else 0 (drives the DB alert). */
@Component
public class DbHealthGauge {

    public DbHealthGauge(DataSource dataSource, MeterRegistry registry) {
        Gauge.builder("kafkashield.db.up", dataSource, DbHealthGauge::check).register(registry);
    }

    private static double check(DataSource ds) {
        try (Connection c = ds.getConnection()) {
            return c.isValid(2) ? 1.0 : 0.0;
        } catch (Exception e) {
            return 0.0;
        }
    }
}
