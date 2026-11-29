# CLAUDE.md - KafkaShield engineering instructions

## Project
Event-driven payment platform: Java 21, Spring Boot 3.5.x, Spring Kafka 3.3.x, Kafka 3.9.x (KRaft), PostgreSQL, Flyway. See architecture/ADR for decisions and architecture/DEPENDENCY-MATRIX.md for version status.

## Non-negotiable correctness rules
- Delivery is at-least-once. Never claim exactly-once across Kafka and PostgreSQL (ADR-001).
- Business effect, inbox row and audit_outbox row commit in ONE PostgreSQL transaction. Acknowledge the offset only after that commit, or after a confirmed retry/DLT publish.
- A failed retry or DLT publish must not acknowledge the source record.
- Idempotency: inbox unique event_id for consumers; Idempotency-Key for the REST API. Kafka producer idempotence does not replace either.
- Partition key defaults to accountId (ADR-002). Retry topics do not preserve order (ADR-003); say so in docs.
- Services never read another service database. Shared code is limited to the four common modules.

## Code rules
- Constructor injection only. Immutable DTOs (records). SOLID, small classes.
- No TODOs, empty classes or placeholders in a completed phase.
- All configuration externalized; no credentials in the repo. Secrets come from environment variables.
- Never log payment credentials or customer data; use SensitiveDataMasker.
- Global exception handling returns common-dto ErrorResponse.
- Flyway for every schema change. Docker health checks on every container.
- Do not add a dependency or config property without confirming it in official documentation.

## Workflow rules
- One module at a time. Build after every significant step. Unit tests per module, integration tests per workflow.
- Investigate root causes; do not make random changes.
- Never record test results or benchmark numbers that were not produced by an actual run. Benchmarks must state hardware and configuration.
- Each phase report lists: what and why, files, walkthrough, configuration, commands, real test results, remaining risks, acceptance criteria.

## Commands
- Full build and tests: `scripts/verify-phase2.sh` (or `mvn -B -ntp clean verify`)
- Resolved versions: `mvn dependency:tree`
