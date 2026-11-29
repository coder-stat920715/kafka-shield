package com.kafkashield.notification.metrics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.notification.config.NotificationProperties;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.client.RestClient;

/** Evaluates the PromQL configured for a logical metric through the Prometheus HTTP API. */
public class PrometheusMetricSource implements MetricSource {

    private static final Logger log = LoggerFactory.getLogger(PrometheusMetricSource.class);

    private final RestClient client;
    private final NotificationProperties props;
    private final ObjectMapper mapper;

    public PrometheusMetricSource(RestClient client, NotificationProperties props, ObjectMapper mapper) {
        this.client = client;
        this.props = props;
        this.mapper = mapper;
    }

    @Override
    public Optional<Double> value(String metric) {
        String promQl = props.metricQueries() == null ? null : props.metricQueries().get(metric);
        if (promQl == null) {
            return Optional.empty();
        }
        try {
            String body = client.get().uri("/api/v1/query?query={q}", promQl).retrieve().body(String.class);
            return parse(mapper, body);
        } catch (RuntimeException e) {
            log.warn("Prometheus query for metric '{}' failed: {}", metric, e.toString());
            return Optional.empty();
        }
    }

    /** Parses an instant-query response; returns empty when there is no sample or the value is NaN. */
    public static Optional<Double> parse(ObjectMapper mapper, String body) {
        try {
            JsonNode root = mapper.readTree(body);
            if (!"success".equals(root.path("status").asText())) {
                return Optional.empty();
            }
            JsonNode result = root.path("data").path("result");
            if (!result.isArray() || result.isEmpty()) {
                return Optional.empty();
            }
            double v = Double.parseDouble(result.get(0).path("value").get(1).asText());
            return Double.isNaN(v) ? Optional.empty() : Optional.of(v);
        } catch (Exception e) {
            return Optional.empty();
        }
    }
}
