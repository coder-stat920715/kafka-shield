package com.kafkashield.notification;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.notification.metrics.PrometheusMetricSource;
import org.junit.jupiter.api.Test;

class PrometheusParsingTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void parsesInstantVector() {
        String body = "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{},\"value\":[1732788000,\"42.5\"]}]}}";
        assertThat(PrometheusMetricSource.parse(mapper, body)).contains(42.5);
    }

    @Test
    void emptyResultMeansNoData() {
        String body = "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[]}}";
        assertThat(PrometheusMetricSource.parse(mapper, body)).isEmpty();
    }

    @Test
    void nanAndErrorsMeanNoData() {
        assertThat(PrometheusMetricSource.parse(mapper,
            "{\"status\":\"success\",\"data\":{\"result\":[{\"value\":[1,\"NaN\"]}]}}")).isEmpty();
        assertThat(PrometheusMetricSource.parse(mapper, "{\"status\":\"error\"}")).isEmpty();
        assertThat(PrometheusMetricSource.parse(mapper, "not json")).isEmpty();
    }
}
