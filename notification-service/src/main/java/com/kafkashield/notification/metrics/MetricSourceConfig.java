package com.kafkashield.notification.metrics;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkashield.notification.config.NotificationProperties;
import java.util.Optional;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.web.client.RestClient;

@Configuration
public class MetricSourceConfig {

    @Bean
    public MetricSource metricSource(NotificationProperties props, ObjectMapper mapper, KafkaAdmin kafkaAdmin) {
        PrometheusMetricSource prometheus = new PrometheusMetricSource(
                RestClient.builder().baseUrl(props.prometheusUrl()).build(), props, mapper);
        KafkaMetricSource kafka = new KafkaMetricSource(kafkaAdmin, props);
        return metric -> kafka.handles(metric) ? kafka.value(metric) : prometheus.value(metric);
    }
}
