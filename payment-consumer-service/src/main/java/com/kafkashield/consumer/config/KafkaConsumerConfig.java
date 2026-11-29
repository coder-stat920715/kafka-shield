package com.kafkashield.consumer.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

/** Manual acknowledgment everywhere: offsets are committed only when the application acknowledges. */
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, byte[]> recordFactory(
            ConsumerFactory<String, byte[]> consumerFactory, ConsumerProperties props, RebalanceListener rebalance) {
        return build(consumerFactory, props.concurrency(), false, rebalance);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, byte[]> batchFactory(
            ConsumerFactory<String, byte[]> consumerFactory, ConsumerProperties props, RebalanceListener rebalance) {
        return build(consumerFactory, props.concurrency(), true, rebalance);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, byte[]> retryFactory(
            ConsumerFactory<String, byte[]> consumerFactory, ConsumerProperties props, RebalanceListener rebalance) {
        return build(consumerFactory, props.retryConcurrency(), false, rebalance);
    }

    private static ConcurrentKafkaListenerContainerFactory<String, byte[]> build(
            ConsumerFactory<String, byte[]> cf, int concurrency, boolean batch, RebalanceListener rebalance) {
        ConcurrentKafkaListenerContainerFactory<String, byte[]> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(concurrency);
        factory.setBatchListener(batch);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.getContainerProperties().setConsumerRebalanceListener(rebalance);
        factory.getContainerProperties().setShutdownTimeout(30_000L);
        return factory;
    }
}
