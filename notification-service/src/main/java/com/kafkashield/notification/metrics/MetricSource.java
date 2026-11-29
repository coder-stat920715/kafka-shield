package com.kafkashield.notification.metrics;

import java.util.Optional;

/** Supplies the current value of a logical metric. Empty means "no data", which never raises or clears an alert. */
public interface MetricSource {

    Optional<Double> value(String metric);
}
