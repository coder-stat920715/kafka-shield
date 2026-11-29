# ADR-010: Kafka 3.9.x on KRaft with the Spring Boot 3.5 line

- Status: Accepted (pending reviewer sign-off)
- Date: 2026-11-28

## Context
Spring Boot 3.5.x pairs with Spring for Apache Kafka 3.3.x. Spring Kafka documents compatibility with Kafka client 3.9.x via an explicit kafka.version override. Kafka 4.0 support requires the Spring Kafka 4.x line, which belongs to Boot 4.x.

## Decision
Use Apache Kafka 3.9.x brokers in KRaft mode and override kafka.version to a 3.9.x client in the parent POM. Latest 3.9 patch found: 3.9.2. Reconfirm with the Maven dependency tree before pinning.

## Consequences
Matches the required Boot 3.5.x. Kafka 3.9 is the last 3.x line, so a later migration to Boot 4 and Kafka 4 is planned as a future enhancement.
