package com.kafkashield.recovery;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class RecoveryServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(RecoveryServiceApplication.class, args);
    }
}
