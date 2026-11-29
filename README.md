# KafkaShield: Enterprise Kafka Event Reliability and Observability Platform

Event-driven payment processing with **at-least-once delivery and idempotent business processing** (Kafka,
PostgreSQL, Spring Boot 3.5, Java 21). It does not claim exactly-once across Kafka and PostgreSQL (ADR-001).

> **Verification status (read first).** Everything in this repository was written without access to Maven, Docker or
> a Kafka cluster. What was actually checked: Java sources of the shared modules compile with `javac`; all other Java
> sources pass a syntax-level pass (only missing third-party jars were reported); migrations parse with the PostgreSQL
> parser; YAML, JSON and shell files parse; the JWT dev tool was run. **No Maven build, unit test, integration test,
> container start or benchmark has been run.** Run the commands below and treat anything that fails as a defect to
> fix, not as a documentation issue. There are no benchmark results in this repository because none were measured.

## 1. Context: what problem does it solve?
Payment events arrive in high volume. Consumers crash, databases go away, messages are duplicated or malformed.
KafkaShield keeps balances correct through all of that, lets operators see where any event is, and lets administrators
replay failed events safely and auditably.

```mermaid
flowchart LR
  Clients[Payment clients] -->|REST| Platform[KafkaShield]
  Operators[Operators / admins] -->|REST + JWT| Platform
  Platform -->|events| Kafka[(Apache Kafka)]
  Platform --> PG[(PostgreSQL)]
  Platform -->|metrics, traces| Obs[Prometheus, Grafana, Jaeger]
```

## 2. Containers

```mermaid
flowchart TB
  subgraph Services
    P[payment-producer-service :8081]
    C[payment-consumer-service :8082]
    R[retry-recovery-service :8083]
    T[message-tracking-service :8084]
    N[notification-service :8085]
  end
  K[(Kafka 3 brokers, KRaft)]
  P -->|payment-events| K
  K -->|payment-events + retry topics| C
  C -->|retry / DLT / audit| K
  K -->|payment-events-dlt| R
  R -->|replay to payment-events| K
  K -->|payment-audit-events| T
  N -->|Admin API, Prometheus| K
  P --- PDB[(producer_db)]
  C --- CDB[(consumer_db)]
  R --- RDB[(recovery_db)]
  T --- TDB[(tracking_db)]
  N --- NDB[(notification_db)]
```

Infrastructure (docker-compose.yml): 3-broker Kafka (KRaft), Schema Registry, Kafka UI, PostgreSQL, MinIO, and an
optional observability profile (Prometheus, Grafana, Jaeger).

## 3. Components and code map
| Service | Key packages / classes |
|---|---|
| producer | `PaymentSubmissionService` (API idempotency), `PaymentCommandService` (one transaction: payment + outbox + idempotency key), `OutboxRelay` (`FOR UPDATE SKIP LOCKED`, confirmed send), `BulkJobRunner` |
| consumer | `PaymentEventProcessor` (parse, validate, process, route), `PaymentProcessingService` (inbox + ledger + audit in one transaction), `InboxRepository.claim` (atomic upsert), `FailureHandler` (retry tiers / DLT, confirmed publish), `ExceptionClassifier`, `AuditOutboxRelay`, `LagService`, `ConsumerControlService` (pause/resume) |
| recovery | `DltListener`, `DltRepository`, `ReplayService`, `ReplayController` |
| tracking | `AuditEventListener`, `TrackingWriter`, `MessageQueryRepository`, `MessageController` |
| notification | `AlertEvaluator`, `AlertStateMachine` (deduplication), `PrometheusMetricSource`, `KafkaMetricSource`, notifiers |
| common | `common-events` (headers, topics, `PaymentEventV1`, `TrackingEventV1`), `common-dto`, `common-exceptions`, `common-observability` |

## 4. Key flows

### Happy path
```mermaid
sequenceDiagram
  participant Client
  participant Prod as Producer service
  participant DB1 as producer_db
  participant K as Kafka
  participant Cons as Consumer service
  participant DB2 as consumer_db
  Client->>Prod: POST /payments (Idempotency-Key)
  Prod->>DB1: TX: payment + outbox + idempotency key
  Prod-->>Client: 202 Accepted
  Prod->>K: outbox relay publishes (acks=all, idempotent)
  K->>Cons: record
  Cons->>DB2: TX: inbox claim + ledger + inbox SUCCESS + audit_outbox
  Cons->>K: acknowledge offset (after commit)
```

### Retry and DLT
```mermaid
sequenceDiagram
  participant Cons as Consumer
  participant R1 as retry-1s / 5s / 30s
  participant DLT as payment-events-dlt
  participant Rec as Recovery service
  Cons->>Cons: failure classified
  alt PERMANENT
    Cons->>DLT: publish (confirmed) then ack
  else TRANSIENT
    Cons->>R1: publish next tier (confirmed) then ack
    R1->>Cons: due record, retry
    Cons->>DLT: after the last tier
  else INFRASTRUCTURE (DB down)
    Cons->>Cons: no ack, back off, re-read (lag grows)
  end
  DLT->>Rec: register dlt_record
  Rec->>Cons: replay via payment-events (same eventId)
```
If the retry/DLT publish cannot be confirmed the record is **not** acknowledged (`RoutingFailedException`).

### Consumer crash recovery
```mermaid
sequenceDiagram
  participant A as Consumer A
  participant B as Consumer B
  participant K as Kafka
  A->>K: poll record (offset 41)
  Note over A: crash before commit
  K->>B: rebalance, B gets the partition at the committed offset
  B->>B: process offset 41 (inbox rejects it if A had already committed the DB transaction)
```

## 5. Reliability design decisions (see architecture/ADR)
* **Outbox / inbox.** Producer writes payment + outbox atomically. Consumer's inbox row is claimed with one atomic
  `INSERT ... ON CONFLICT DO UPDATE ... WHERE status NOT IN ('SUCCESS','REPLAYED')`; the ledger has a unique
  `(event_id, entry_type)` constraint as a second guard.
* **Offsets.** Manual acknowledgment only. The *committed offset* trails the *position* by in-flight records and only
  means "done" because we acknowledge after the DB commit (or confirmed failure routing). *Log end offset - committed*
  is the lag exposed by `GET /api/v1/consumer/lag` and Grafana.
* **Partition key and ordering.** Key = payer accountId. Ordering is guaranteed only within a partition. Retry topics
  break ordering (E1 can be applied after E2 once it fails). Alternative for strict ordering: blocking in-place retries
  on the main topic (stalls the partition) or per-account parking.
* **Blocking vs non-blocking retry.** Blocking retries keep order but stall the partition. Non-blocking retry topics keep
  throughput but give up ordering. Retry delays here use `Acknowledgment.nack(Duration)` on a dedicated container.
* **Audit separation.** Business transaction writes only payment, inbox and an `audit_outbox` row. Tracking tables are
  filled asynchronously from `payment-audit-events` (ADR-005).
* **Producer idempotence vs API idempotency.** Kafka idempotence de-duplicates broker retries only. Client duplicates are
  handled by the `Idempotency-Key` table.

## 6. Per-service summary (six dimensions)
**Producer.** Purpose: accept payments, guarantee they are published. KPIs: outbox pending/oldest age, publish failure
rate. Data flow: REST -> DB (one TX) -> Kafka; a Kafka outage delays publication but never loses an accepted payment.
Tech: Spring Web/JPA/JDBC, Spring Kafka (limit: relay holds row locks during a send). Scale: stateless, multiple relays via
`SKIP LOCKED`. Operate: `/actuator/prometheus`, `GET /api/v1/payments/producer/metrics`; stuck rows show `last_error`.

**Consumer.** Purpose: apply payments exactly once in effect. KPIs: lag, e2e latency, duplicate/retry/DLT rates. Failure
impact: DB down = lag grows, no loss. Tech: Spring Kafka manual ack, JDBC (limit: one transaction per record). Scale: up
to 12 instances (partitions), concurrency 3 per instance. Operate: pause/resume, lag endpoint.

**Recovery.** Purpose: DLT registry and controlled replay. KPIs: open DLT size/age, replay success. Failure impact: DB
down delays registration, DLT records stay unacknowledged. Security: replay requires ADMIN/OPERATOR JWT, bulk ADMIN only,
every call in `admin_audit_log`, replay limit per event.

**Tracking.** Purpose: answer "where is event X". KPIs: tracking lag, skipped events. Failure impact: tracking is
eventually consistent and never blocks business processing. Limits: redelivery can append a duplicate history row.

**Notification.** Purpose: alerts with deduplication and recovery notices. KPIs: time to detect. Limits: depends on
Prometheus for most metrics; no data never fires or clears an alert.

## 7. Security
JWT (RS256) resource servers in consumer, recovery, tracking and notification; roles ADMIN, OPERATOR, VIEWER from the
`roles` claim. Secrets only from environment variables. Card-like numbers are masked in logs and DLT error headers.
Not done: the producer service still trusts an `X-Client-Id` header (no JWT yet); Kafka SASL/SCRAM and TLS examples are
not provided; Spring Security rules have no ArchUnit-style enforcement tests.

## 8. Run it locally
```bash
cp .env.example .env            # fill in every blank value
docker compose --profile cluster up -d --wait          # or --profile dev for one broker
scripts/verify-infrastructure.sh                       # cluster checks
mvn -B -ntp clean verify                               # build + tests (Docker needed for *IT and *MigrationTest)

python3 scripts/dev-token.py ADMIN                     # creates secrets/ keys, prints a JWT
export JWT_PUBLIC_KEY_PATH=$PWD/secrets/jwt-public.pem
export PRODUCER_DB_PASSWORD=... CONSUMER_DB_PASSWORD=... RECOVERY_DB_PASSWORD=... TRACKING_DB_PASSWORD=... NOTIFICATION_DB_PASSWORD=...
for s in payment-producer-service payment-consumer-service retry-recovery-service message-tracking-service notification-service; do
  (java -jar $s/target/$s-0.1.0-SNAPSHOT.jar &) ; done
# first run against an empty broker: set kafkashield.topics.auto-create=true for the producer, or rely on the compose topic init job
```
Path routing: the spec's `/api/v1/messages/**` is split by method: GET (search, history, lag, statistics) is served by
message-tracking-service (:8084); `POST .../replay` and `.../dlt/replay/bulk` by retry-recovery-service (:8083).

Docker image for a service: build the jar, then `docker build -t kafkashield/payment-producer-service payment-producer-service`
(Dockerfile exists for the producer only; Compose entries for the applications are not written).

## 9. API summary
Producer: `POST /api/v1/payments`, `POST /api/v1/payments/bulk`, `GET /api/v1/payments/bulk/{jobId}`,
`GET /api/v1/payments/{id}`, `GET /api/v1/payments/{id}/events`, `GET /api/v1/payments/producer/metrics`.
Tracking: `GET /api/v1/messages/{eventId}`, `/{eventId}/history`, `/search`, `/status/{status}`, `/failed`, `/dlt`,
`/lag`, `/statistics` (pagination via `page`, `size`, `sort=field,asc|desc`).
Recovery: `POST /api/v1/messages/{eventId}/replay`, `POST /api/v1/messages/dlt/replay/bulk`, `GET /api/v1/dlt`.
Consumer admin: `POST /api/v1/consumer/pause|resume`, `GET /api/v1/consumer/status|lag`.
Notification: `GET /api/v1/alerts/rules|active|history`, `PUT /api/v1/alerts/rules/{id}`.
All errors use the same `ErrorResponse` body. OpenAPI/Swagger is **not** generated yet.

## 10. Known limitations and open work (honest list)
1. Nothing has been built or run (see top). Expect compile and test fixes on first run.
2. Events are JSON; Avro + Schema Registry is provisioned in Compose but not wired into the services.
3. Large-payload claim-check (scenario 10) and the Saga extension are not implemented.
4. Producer has no JWT; no Kafka SASL/TLS; no OpenAPI; no application containers in Compose except one Dockerfile.
5. No performance tests (Gatling/k6) and therefore no benchmark report. Alert thresholds are untuned defaults.
6. No ArchUnit architecture tests, no WireMock tests.
7. Kafka broker/replication Grafana panels need a JMX or Kafka exporter that is not included.
8. Combined KRaft broker+controller mode is for demos only.
9. Image tags in `.env.example` are unverified until you `docker compose pull`.
10. Tracking history may contain duplicate rows after a crash between commit and offset commit.
