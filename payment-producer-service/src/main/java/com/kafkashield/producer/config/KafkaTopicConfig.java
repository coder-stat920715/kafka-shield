package com.kafkashield.producer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** Creates the main topic for local development and tests only. Real environments use infrastructure/kafka/create-topics.sh. */
@Configuration
@ConditionalOnProperty(name = "kafkashield.topics.auto-create", havingValue = "true")
public class KafkaTopicConfig {

    @Bean
    public NewTopic paymentEventsTopic(ProducerProperties properties) {
        return TopicBuilder.name(properties.topic()).partitions(6).replicas(1).build();
    }
}
