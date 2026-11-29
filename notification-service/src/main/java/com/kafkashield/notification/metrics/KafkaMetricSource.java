package com.kafkashield.notification.metrics;

import com.kafkashield.notification.config.NotificationProperties;
import jakarta.annotation.PreDestroy;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaAdmin;

/** Broker availability and replication health come straight from the Kafka Admin API. */
public class KafkaMetricSource implements MetricSource {

    private static final Logger log = LoggerFactory.getLogger(KafkaMetricSource.class);

    private final AdminClient admin;
    private final NotificationProperties props;

    public KafkaMetricSource(KafkaAdmin kafkaAdmin, NotificationProperties props) {
        this.admin = AdminClient.create(kafkaAdmin.getConfigurationProperties());
        this.props = props;
    }

    public boolean handles(String metric) {
        return metric.equals("kafka_brokers_up") || metric.equals("under_replicated_partitions");
    }

    @Override
    public Optional<Double> value(String metric) {
        try {
            if (metric.equals("kafka_brokers_up")) {
                return Optional.of((double) admin.describeCluster().nodes().get(10, TimeUnit.SECONDS).size());
            }
            if (metric.equals("under_replicated_partitions")) {
                double count = 0;
                for (TopicDescription d : admin.describeTopics(props.kafkaTopics()).allTopicNames()
                        .get(10, TimeUnit.SECONDS).values()) {
                    for (TopicPartitionInfo p : d.partitions()) {
                        if (p.isr().size() < p.replicas().size()) {
                            count++;
                        }
                    }
                }
                return Optional.of(count);
            }
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        } catch (Exception e) {
            // Cluster unreachable: report zero brokers so the broker-down alert can fire.
            log.warn("Kafka admin query for '{}' failed: {}", metric, e.toString());
            return metric.equals("kafka_brokers_up") ? Optional.of(0.0) : Optional.empty();
        }
    }

    @PreDestroy
    void close() {
        admin.close();
    }
}
