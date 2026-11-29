package com.kafkashield.recovery.config;

import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, byte[]> dltFactory(ConsumerFactory<String, byte[]> cf) {
        ConcurrentKafkaListenerContainerFactory<String, byte[]> f = new ConcurrentKafkaListenerContainerFactory<>();
        f.setConsumerFactory(cf);
        f.setConcurrency(1);
        f.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        f.getContainerProperties().setShutdownTimeout(30_000L);
        return f;
    }

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }
}
