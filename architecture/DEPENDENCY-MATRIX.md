# Dependency matrix (Phase 1)

Status key: VERIFIED = confirmed from an official page during Phase 1. TO PIN = will be resolved with Maven in Phase 2, not guessed here.

| Component | Target | Status | Source |
|---|---|---|---|
| Java | 21 | Required by brief | n/a |
| Spring Boot | 3.5.x, latest listed 3.5.16 | VERIFIED | docs.spring.io Boot 3.5 dependency versions page |
| Spring for Apache Kafka | 3.3.x line (Boot 3.5 pairing) | Line VERIFIED, exact patch TO PIN | spring.io blog, Spring Kafka docs |
| kafka-clients | 3.9.x via kafka.version override | Compatibility VERIFIED, version TO PIN | Spring Kafka override docs |
| Apache Kafka broker | 3.9.x KRaft, latest 3.9.2 | VERIFIED | kafka.apache.org release announcements |
| Confluent Schema Registry and Avro serializer | compatible with kafka-clients 3.9.x | TO PIN | Confluent docs and Maven Central |
| PostgreSQL, Flyway | current supported | TO PIN | official docs |
| Testcontainers, Resilience4j, Micrometer, OpenTelemetry | Boot-managed where available | TO PIN | mvn dependency:tree |
| Prometheus, Grafana, Jaeger, Kafka UI, MinIO | current images | TO PIN | image tags recorded in docker-compose |

Rule: Phase 2 produces `mvn dependency:tree` output and this table is updated with the exact resolved versions. Nothing marked TO PIN is assumed.

## Container images (Phase 3) - all UNVERIFIED until `docker compose pull` succeeds

| Image | Default in compose | Status |
|---|---|---|
| Apache Kafka | apache/kafka:3.9.1 | Official image env-var style confirmed from Docker Hub docs; tag existence not confirmed |
| Schema Registry | confluentinc/cp-schema-registry:7.9.0 | Assumed to pair with Kafka 3.9; not confirmed |
| Kafka UI | ghcr.io/kafbat/kafka-ui:latest | Not confirmed; pin a version after first pull |
| PostgreSQL | postgres:17 | Not confirmed |
| MinIO | quay.io/minio/minio:latest | Not confirmed; healthcheck `mc ready local` assumed present |
