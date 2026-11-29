# KafkaShield --- Enterprise Kafka Event Reliability & Observability Platform

> **Purpose:** A reference implementation for reliable, traceable,
> recoverable, high-volume payment-event processing using Java 21,
> Spring Boot 3.5, Apache Kafka and PostgreSQL.
>
> **Delivery model:** At-least-once Kafka delivery with idempotent
> business processing. KafkaShield does **not** claim a single
> distributed exactly-once transaction spanning Kafka and PostgreSQL.
>
> **Repository:** https://github.com/coder-stat920715/kafka-shield

------------------------------------------------------------------------

## Table of contents

1.  [Executive overview](#1-executive-overview)
2.  [Business problem and
    objectives](#2-business-problem-and-objectives)
3.  [Technology stack](#3-technology-stack)
4.  [Architecture using the Four C's](#4-architecture-using-the-four-cs)
    -   [Context](#context--level-1)
    -   [Containers](#containers--level-2)
    -   [Components](#components--level-3)
    -   [Code](#code--level-4)
5.  [High-Level Design](#5-high-level-design-hld)
6.  [End-to-end business workflow](#6-end-to-end-business-workflow)
7.  [Producer design and
    implementation](#7-producer-design-and-implementation)
8.  [Consumer design and
    implementation](#8-consumer-design-and-implementation)
9.  [Retry, recovery and Dead Letter
    Topic](#9-retry-recovery-and-dead-letter-topic)
10. [Message tracking and audit](#10-message-tracking-and-audit)
11. [Notification and observability](#11-notification-and-observability)
12. [Low-Level Design](#12-low-level-design-lld)
13. [Microservice component catalogue --- six
    dimensions](#13-microservice-component-catalogue--six-dimensions)
14. [Kafka topic, partition and ordering
    strategy](#14-kafka-topic-partition-and-ordering-strategy)
15. [Database and transaction
    design](#15-database-and-transaction-design)
16. [Reliability guarantees and failure
    semantics](#16-reliability-guarantees-and-failure-semantics)
17. [Security and compliance
    considerations](#17-security-and-compliance-considerations)
18. [KPIs, SLOs and performance
    strategy](#18-kpis-slos-and-performance-strategy)
19. [API overview](#19-api-overview)
20. [Repository structure](#20-repository-structure)
21. [Local setup and execution](#21-local-setup-and-execution)
22. [Failure simulation and operational
    runbooks](#22-failure-simulation-and-operational-runbooks)
23. [Testing strategy](#23-testing-strategy)
24. [Known limitations and implementation
    status](#24-known-limitations-and-implementation-status)
25. [Architecture decisions and
    trade-offs](#25-architecture-decisions-and-trade-offs)
26. [Interview explanation](#26-interview-explanation)
27. [Future enhancements](#27-future-enhancements)

------------------------------------------------------------------------

## 1. Executive overview

KafkaShield is an event-driven payment-processing reference platform
designed to demonstrate how a distributed application can safely process
a large volume of asynchronous events while remaining observable and
recoverable.

The system addresses common production challenges:

-   Producers publish events while Kafka or downstream infrastructure
    may be unavailable.
-   Consumers may crash while processing a record.
-   A database transaction may succeed even though the Kafka offset
    commit subsequently fails.
-   The same event may be delivered more than once.
-   Temporary infrastructure errors need retry, while permanent business
    or payload errors need controlled failure handling.
-   A failed event must remain discoverable, diagnosable and replayable.
-   Consumer lag can grow when event arrival rate exceeds processing
    capacity.
-   Operations teams need to answer: **"Where is event `X`, what
    happened to it, and what should we do next?"**

KafkaShield combines the following patterns:

-   Transactional Outbox on the producer side.
-   Idempotency for client payment submissions.
-   Idempotent consumer / Inbox Pattern.
-   Manual offset acknowledgement.
-   Partitioned topics and consumer groups.
-   Retry tiers and Dead Letter Topic (DLT).
-   Confirmed failure routing before acknowledging the source record.
-   Asynchronous audit publication and message lifecycle tracking.
-   Controlled, authorized DLT replay.
-   Metrics, logs, traces and operational alerts.

### Core reliability principle

The platform deliberately separates **business correctness** from
**operational observability**:

1.  Business correctness is enforced transactionally in the service's
    PostgreSQL database.
2.  Kafka offsets are acknowledged only after the business transaction
    commits or a failure has been safely routed.
3.  Operational audit events are published asynchronously so that
    tracking infrastructure does not become a synchronous dependency of
    payment processing.

------------------------------------------------------------------------

## 2. Business problem and objectives

### 2.1 Example business scenario

A payment client submits a payment. The producer accepts the request and
publishes a payment event. Multiple consumer instances process events in
parallel and update a payment ledger.

A production system must remain correct when:

-   The client repeats the same HTTP request.
-   The producer process stops after committing its database
    transaction.
-   Kafka is temporarily unavailable.
-   A consumer crashes after updating the database but before committing
    its offset.
-   PostgreSQL is unavailable.
-   A message is malformed.
-   A downstream operation times out.
-   A retry topic or DLT cannot accept a record.
-   An operator needs to replay a failed event.

### 2.2 Functional objectives

  -----------------------------------------------------------------------
  Objective                           KafkaShield approach
  ----------------------------------- -----------------------------------
  Accept payment requests             REST API in Payment Producer

  Avoid duplicate client submissions  API idempotency key

  Avoid lost publish intent           Transactional Outbox

  Scale event processing              Kafka partitions and consumer
                                      groups

  Avoid duplicate business effects    Inbox claim and unique ledger
                                      constraint

  Handle transient errors             Retry tiers

  Isolate permanent/exhausted         DLT
  failures                            

  Trace message lifecycle             Audit events and tracking database

  Replay safely                       Authenticated recovery API and
                                      preserved event ID

  Detect operational incidents        Micrometer/Prometheus metrics and
                                      alert evaluation
  -----------------------------------------------------------------------

### 2.3 Non-functional objectives

-   **Reliability:** accepted payment intent remains durable in the
    producer database until published.
-   **Consistency:** payment/ledger changes and inbox state are
    committed in one local database transaction.
-   **Scalability:** stateless service instances can scale horizontally
    within partition and database capacity.
-   **Observability:** metrics, structured logs, trace context and
    business event history are available.
-   **Security:** administrative actions are role-protected where
    implemented; secrets are externalized.
-   **Recoverability:** retries, DLT retention and replay provide
    controlled recovery paths.

------------------------------------------------------------------------

## 3. Technology stack

  --------------------------------------------------------------------------
  Layer                   Technology                 Responsibility
  ----------------------- -------------------------- -----------------------
  Language                Java 21                    Application
                                                     implementation

  Framework               Spring Boot 3.5.x          Microservice runtime
                                                     and dependency
                                                     management

  Messaging               Apache Kafka, KRaft        Durable partitioned
                                                     event log

  Kafka integration       Spring Kafka               Producer, listener
                                                     containers,
                                                     acknowledgement and
                                                     error handling

  Persistence             PostgreSQL                 Payment, outbox, inbox,
                                                     ledger, recovery and
                                                     tracking state

  Database access         Spring Data / JDBC as used Persistence and
                          by modules                 transaction management

  Schema infrastructure   Confluent Schema Registry  Infrastructure
                          in Compose                 provisioned for schema
                                                     governance

  Object storage          MinIO in Compose           Local S3-compatible
                                                     infrastructure

  Local orchestration     Docker Compose             Kafka and supporting
                                                     infrastructure profiles

  Kafka UI                Kafka UI                   Topic, partition,
                                                     consumer-group
                                                     inspection

  Metrics                 Micrometer, Prometheus     Application and
                                                     operational metrics

  Dashboards              Grafana                    Visualization and alert
                                                     dashboards

  Tracing                 Jaeger /                   Distributed trace
                          OpenTelemetry-compatible   visualization
                          setup                      

  Authentication          Spring Security, JWT RS256 Role-based API access
                                                     in protected services

  Database migrations     Flyway                     Versioned schema
                                                     changes

  Testing                 JUnit 5, Mockito,          Unit and integration
                          Testcontainers (where      test strategy
                          configured)                
  --------------------------------------------------------------------------

> Dependency versions and runtime behavior must be verified by running
> the Maven build and Compose profiles in the target environment. See
> [implementation
> status](#24-known-limitations-and-implementation-status).

------------------------------------------------------------------------

# 4. Architecture using the Four C's

The Four C's describe the system at progressively deeper levels of
abstraction: **Context, Containers, Components and Code**.

## Context --- Level 1

### System context

KafkaShield sits between payment clients, operators, Kafka, persistence
systems and observability infrastructure.

``` mermaid
flowchart LR
    Client[Payment Clients] -->|Submit payment REST request| Producer[KafkaShield Platform]
    Operator[Operations / Admin] -->|JWT-protected APIs| Platform[KafkaShield Operations]
    Producer --> Kafka[(Apache Kafka)]
    Kafka --> Consumer[Payment Consumer]
    Consumer --> DB[(PostgreSQL)]
    Kafka --> Tracking[Message Tracking]
    Kafka --> Recovery[Retry & Recovery]
    Platform --> Notify[Notification Service]
    Platform --> Obs[Prometheus / Grafana / Tracing]
```

### External actors

  -----------------------------------------------------------------------
  Actor                               Responsibility
  ----------------------------------- -----------------------------------
  Payment client                      Submits a payment and supplies an
                                      idempotency key

  Operator                            Searches event state and
                                      investigates failures

  Administrator                       Performs authorized replay and
                                      operational actions

  Kafka cluster                       Stores and distributes event
                                      records

  PostgreSQL                          Stores durable business and
                                      operational state

  Monitoring platform                 Collects metrics, visualizes health
                                      and triggers alerts
  -----------------------------------------------------------------------

### System boundary

KafkaShield owns payment event acceptance, event publication,
consumption, local business processing, retry/recovery, message tracking
and alert evaluation.

External payment gateways, banking rails and real customer identity
systems are outside this reference application's demonstrated boundary.

## Containers --- Level 2

### Logical container architecture

``` mermaid
flowchart TB
    subgraph Apps[KafkaShield independently deployable services]
      P[Payment Producer :8081]
      C[Payment Consumer :8082]
      R[Retry & Recovery :8083]
      T[Message Tracking :8084]
      N[Notification :8085]
    end

    subgraph Messaging[Kafka KRaft cluster]
      K[(Kafka topics and partitions)]
    end

    subgraph Data[Service-owned PostgreSQL databases]
      PDB[(producer_db)]
      CDB[(consumer_db)]
      RDB[(recovery_db)]
      TDB[(tracking_db)]
      NDB[(notification_db)]
    end

    P --> PDB
    P -->|Outbox relay| K
    K -->|payment events / retry records| C
    C --> CDB
    C -->|retry, DLT, audit events| K
    K -->|DLT| R
    R --> RDB
    R -->|replay event| K
    K -->|audit events| T
    T --> TDB
    N --> NDB
    N -->|Kafka Admin / Prometheus metrics| K
```

### Container responsibilities

  -------------------------------------------------------------------------------
  Container                         Port Main             Persistent data
                                         responsibility   
  ---------------- --------------------- ---------------- -----------------------
  Payment Producer                  8081 Accept payment   `producer_db`
                                         requests,        
                                         idempotency,     
                                         outbox           
                                         publishing       

  Payment Consumer                  8082 Consume,         `consumer_db`
                                         validate,        
                                         process and      
                                         route payment    
                                         events           

  Retry & Recovery                  8083 Register DLT     `recovery_db`
                                         records and      
                                         administer       
                                         replay           

  Message Tracking                  8084 Query event      `tracking_db`
                                         state and        
                                         processing       
                                         history          

  Notification                      8085 Evaluate alert   `notification_db`
                                         conditions and   
                                         deduplicate      
                                         incidents        

  Kafka                  9092 internal / Event storage    Kafka broker volumes
                   mapped external ports and distribution 

  Schema Registry  8081 in its container Schema           Registry-backed Kafka
                                         registration     state
                                         infrastructure   

  Kafka UI         8085 in its container Topic and        None
                                         consumer-group   
                                         inspection       

  Prometheus /         Profile-dependent Metrics,         Monitoring
  Grafana / Jaeger                       dashboards and   volumes/configuration
                                         traces           
  -------------------------------------------------------------------------------

> Host port numbers may overlap between different Compose profiles or
> containers because container ports are isolated. Use the actual
> Compose service mapping when connecting from the host.

### Database-per-service principle

Each microservice has its own logical database/schema boundary. A
service should not directly read or write another service's tables.
Cross-service state is exchanged through Kafka events and public APIs.

## Components --- Level 3

The component responsibilities are described in detail in [Section
13](#13-microservice-component-catalogue--six-dimensions).

At a glance:

  -----------------------------------------------------------------------
  Service                             Important components
  ----------------------------------- -----------------------------------
  Producer                            `PaymentSubmissionService`,
                                      `PaymentCommandService`,
                                      `OutboxRelay`, `BulkJobRunner`

  Consumer                            `PaymentEventProcessor`,
                                      `PaymentProcessingService`,
                                      `InboxRepository`,
                                      `FailureHandler`,
                                      `ExceptionClassifier`,
                                      `AuditOutboxRelay`, `LagService`,
                                      `ConsumerControlService`

  Recovery                            `DltListener`, `DltRepository`,
                                      `ReplayService`, `ReplayController`

  Tracking                            `AuditEventListener`,
                                      `TrackingWriter`,
                                      `MessageQueryRepository`,
                                      `MessageController`

  Notification                        `AlertEvaluator`,
                                      `AlertStateMachine`,
                                      `PrometheusMetricSource`,
                                      `KafkaMetricSource`, notification
                                      adapters
  -----------------------------------------------------------------------

## Code --- Level 4

The code-level view focuses on the classes, database constraints,
transaction boundaries, Kafka headers, listener behavior and
failure-handling paths.

Examples of important code-level responsibilities:

-   `PaymentCommandService`: writes payment, outbox record and API
    idempotency state in one producer database transaction.
-   `OutboxRelay`: claims pending rows using `FOR UPDATE SKIP LOCKED`,
    publishes and records confirmed delivery.
-   `PaymentProcessingService`: performs inbox claim, ledger update,
    success state and audit-outbox insertion in one consumer database
    transaction.
-   `InboxRepository.claim`: uses an atomic database upsert to prevent
    concurrent duplicate claims.
-   `FailureHandler`: classifies errors and routes transient/permanent
    failures.
-   `ReplayService`: re-publishes a retained DLT event with the original
    event identity and replay metadata.

The implementation-specific code map is summarized in [Section
20](#20-repository-structure). Always inspect the current source before
changing a class or assuming a method signature.

------------------------------------------------------------------------

# 5. High-Level Design (HLD)

## 5.1 Design principles

1.  **Durable acceptance:** a successful producer API response means the
    payment and its publish intent have been committed to the producer
    database.
2.  **Asynchronous publication:** an outbox relay publishes committed
    events to Kafka.
3.  **Partitioned processing:** Kafka distributes records across
    partitions and consumer-group members.
4.  **Local atomicity:** each consumer's business update and inbox
    status are committed in one PostgreSQL transaction.
5.  **Safe acknowledgement:** acknowledge only after the business
    transaction commits or the failed record is confirmed in its
    recovery destination.
6.  **Failure classification:** transient infrastructure errors,
    permanent invalid events and business rejections follow different
    paths.
7.  **Asynchronous tracking:** audit events are emitted separately from
    the critical payment transaction.
8.  **Controlled recovery:** DLT replay is authenticated, auditable and
    idempotent.
9.  **Observable operations:** consumer lag, throughput, failures, retry
    volume and DLT age are measurable.

## 5.2 Logical data flow

``` mermaid
flowchart TD
    A[Client submits payment] --> B[Producer validates request]
    B --> C[API idempotency check]
    C --> D[DB transaction: payment + outbox + idempotency]
    D --> E[Return 202 Accepted]
    E --> F[Outbox relay publishes to Kafka]
    F --> G[Kafka payment-events partition]
    G --> H[Consumer receives record]
    H --> I[Validate and classify]
    I --> J[DB transaction: inbox + ledger + audit outbox]
    J --> K[Commit Kafka offset]
    K --> L[Audit event published]
    L --> M[Tracking service updates lifecycle]
    I -->|Transient failure| N[Retry tier]
    I -->|Permanent / exhausted| O[DLT]
    O --> P[Recovery service registers failure]
    P --> Q[Authorized replay]
    Q --> G
```

## 5.3 Critical transaction boundaries

  -----------------------------------------------------------------------
  Boundary                Atomic operations       Why
  ----------------------- ----------------------- -----------------------
  Producer DB transaction Payment + outbox +      Avoids accepted payment
                          idempotency key         without durable publish
                                                  intent

  Consumer DB transaction Inbox claim + ledger    Prevents duplicate
                          effect + inbox          financial effect on
                          success + audit outbox  redelivery

  Recovery DB transaction DLT registration and    Makes operational
                          replay audit state      recovery traceable

  Tracking DB transaction Tracking projection     Keeps tracking
                          update/history append   independently queryable
  -----------------------------------------------------------------------

Kafka offset commits are not part of the PostgreSQL transaction. The
design therefore assumes redelivery is possible and makes business
processing idempotent.

------------------------------------------------------------------------

# 6. End-to-end business workflow

## 6.1 Happy path

``` mermaid
sequenceDiagram
    autonumber
    participant Client
    participant P as Producer Service
    participant PDB as producer_db
    participant K as Kafka
    participant C as Consumer Service
    participant CDB as consumer_db
    participant T as Tracking Service

    Client->>P: POST /api/v1/payments + Idempotency-Key
    P->>P: Validate request and create eventId/correlationId
    P->>PDB: BEGIN TX
    P->>PDB: Insert payment + outbox + idempotency key
    P->>PDB: COMMIT
    P-->>Client: 202 Accepted
    P->>K: Outbox relay publishes event (acks=all)
    K-->>P: Broker acknowledgement
    K->>C: Deliver payment event
    C->>CDB: BEGIN TX
    C->>CDB: Claim inbox eventId
    C->>CDB: Apply ledger/payment operation
    C->>CDB: Mark inbox SUCCESS + insert audit_outbox
    C->>CDB: COMMIT
    C->>K: Acknowledge offset
    C->>K: Audit relay publishes payment-audit-events
    K->>T: Deliver audit event
    T->>T: Update message tracking projection/history
```

### Detailed steps

1.  Client sends a payment request with an `Idempotency-Key`.
2.  Producer validates required fields, amount and business constraints.
3.  Producer creates a unique `eventId` and `correlationId`.
4.  `PaymentCommandService` commits payment, outbox and idempotency data
    in one transaction.
5.  Producer returns `202 Accepted`; publication is asynchronous.
6.  `OutboxRelay` claims pending outbox rows and sends the event.
7.  Producer records publication confirmation after receiving the Kafka
    send result.
8.  Kafka stores the event in the selected partition.
9.  Consumer group member receives the event.
10. Consumer validates the envelope and business payload.
11. Consumer starts a PostgreSQL transaction.
12. Inbox claim prevents a duplicate event from applying a second
    business effect.
13. Ledger/business update, inbox success and audit-outbox insertion
    commit together.
14. Consumer acknowledges the Kafka record after the database
    transaction succeeds.
15. Audit relay publishes the audit event.
16. Tracking service asynchronously updates the searchable lifecycle
    projection.

## 6.2 Producer crash after database commit

``` mermaid
sequenceDiagram
    participant Client
    participant P as Producer
    participant DB as producer_db
    participant K as Kafka

    Client->>P: Submit payment
    P->>DB: Commit payment + outbox
    P-->>Client: 202 Accepted
    Note over P: Process crashes before publish
    Note over DB: Outbox row remains PENDING
    P->>P: Restart
    P->>DB: Claim pending outbox row
    P->>K: Publish event
    K-->>P: Confirm send
    P->>DB: Mark outbox published
```

The Outbox Pattern makes the event publication intent durable. The relay
may publish a record more than once if it crashes after Kafka accepted
the event but before the outbox row was marked published. The consumer
Inbox Pattern handles that duplicate safely.

## 6.3 Consumer crash after database commit

``` mermaid
sequenceDiagram
    participant K as Kafka
    participant A as Consumer A
    participant DB as consumer_db
    participant B as Consumer B

    K->>A: Deliver offset 41
    A->>DB: Commit inbox + ledger + SUCCESS
    Note over A: Crash before Kafka offset commit
    K->>B: Rebalance and redeliver offset 41
    B->>DB: Attempt inbox claim
    DB-->>B: Event already SUCCESS
    B->>K: Acknowledge safely
```

The payment is not applied twice because the inbox record and ledger
uniqueness constraint protect the business effect. Kafka may redeliver
the record; duplicate delivery is expected in an at-least-once design.

------------------------------------------------------------------------

# 7. Producer design and implementation

## 7.1 Primary purpose

The Payment Producer Service accepts payment commands, persists them
reliably and publishes payment events to Kafka without making Kafka
availability a prerequisite for durable request acceptance.

## 7.2 Producer processing sequence

``` mermaid
flowchart TD
    A[POST /api/v1/payments] --> B[Validate request]
    B --> C[Read Idempotency-Key]
    C --> D{Previously accepted?}
    D -->|Yes| E[Return existing result]
    D -->|No| F[Generate paymentId / eventId / correlationId]
    F --> G[DB transaction]
    G --> H[Insert payment]
    H --> I[Insert outbox event]
    I --> J[Persist idempotency key]
    J --> K[Commit DB transaction]
    K --> L[Return 202 Accepted]
    L --> M[OutboxRelay claims pending rows]
    M --> N[KafkaTemplate send]
    N --> O{Broker confirmed?}
    O -->|Yes| P[Mark outbox PUBLISHED]
    O -->|No| Q[Keep retryable state and error details]
```

## 7.3 Idempotent publishing and delivery configuration

The producer configuration is designed around the following principles:

  -----------------------------------------------------------------------------
  Setting / mechanism                       Intended behavior
  ----------------------------------------- -----------------------------------
  `acks=all`                                Wait for acknowledgement from all
                                            in-sync replicas

  `enable.idempotence=true`                 Deduplicate producer retries within
                                            Kafka's idempotent producer
                                            semantics

  `max.in.flight.requests.per.connection`   Keep a value compatible with
                                            idempotent producer ordering
                                            guarantees

  `delivery.timeout.ms`                     Bound the overall time allowed for
                                            delivery

  `compression.type`                        Reduce network and storage cost
                                            where payloads benefit

  `batch.size` / `linger.ms`                Trade a small amount of batching
                                            delay for throughput

  Send callback/result                      Capture success or failure and
                                            update outbox state
  -----------------------------------------------------------------------------

> Kafka producer idempotence does not replace API idempotency. A client
> can submit the same business request twice with two different HTTP
> connections. The producer's idempotency-key persistence protects that
> business boundary.

## 7.4 Transactional Outbox

The producer transaction writes:

-   Payment/business row.
-   Outbox event row.
-   Client idempotency key and request/result association.

The outbox relay uses `FOR UPDATE SKIP LOCKED` so multiple relay
instances can claim different pending rows without processing the same
row concurrently.

The relay must not mark an event as published before Kafka confirms the
send. If the process crashes after Kafka accepts the event but before
the database update, the event may be sent again after restart. This is
an intentional at-least-once publication behavior.

## 7.5 Event envelope

A representative event contract:

``` json
{
  "eventId": "evt-7d1b7d8e",
  "eventType": "PAYMENT_CREATED",
  "schemaVersion": 1,
  "paymentId": "pay-10001",
  "accountId": "acct-20001",
  "correlationId": "corr-9b4c",
  "occurredAt": "2026-11-29T08:00:00Z",
  "amount": 1250.00,
  "currency": "INR"
}
```

The exact DTO and serialization format must follow the current
common-events module. The sample is illustrative.

### Recommended Kafka headers

-   `eventId`
-   `correlationId`
-   `traceparent` (when tracing is enabled)
-   `eventType`
-   `schemaVersion`
-   `contentType`
-   `sourceService`

Avoid placing secrets, credentials or full sensitive payment details in
Kafka headers.

## 7.6 Producer KPIs

-   Outbox pending row count.
-   Age of oldest pending outbox record.
-   Publish success/failure rate.
-   Publish acknowledgement latency.
-   Producer throughput (records/sec).
-   Duplicate API request rate.
-   Outbox relay processing duration.

## 7.7 Producer failure behavior

  -----------------------------------------------------------------------
  Failure                             Expected behavior
  ----------------------------------- -----------------------------------
  Kafka unavailable                   Outbox rows remain pending; relay
                                      retries later

  Producer crashes after DB commit    Relay publishes after restart

  Kafka accepted, DB update failed    Duplicate publication is possible;
                                      consumer deduplicates

  Duplicate client request            Existing idempotent result is
                                      returned

  Invalid request                     Reject before creating
                                      payment/outbox records
  -----------------------------------------------------------------------

------------------------------------------------------------------------

# 8. Consumer design and implementation

## 8.1 Primary purpose

The Payment Consumer Service reads payment events, applies business
effects safely, maintains inbox/idempotency state, routes failures and
emits operational audit events.

## 8.2 Consumer group and partition processing

Kafka topics are partitioned. A consumer group distributes assigned
partitions among group members.

For example, with six partitions and three consumer instances:

  Consumer instance   Assigned partitions
  ------------------- ---------------------
  Consumer A          P0, P1
  Consumer B          P2, P3
  Consumer C          P4, P5

Within a consumer group, a partition is assigned to one consumer member
at a time. Adding more consumer instances than the topic has partitions
does not increase active partition parallelism for that group.

The repository's documented configuration targets up to 12 instances
with concurrency 3 per instance; this is a configuration/capacity
intention, not a measured throughput guarantee. Validate actual
assignment, partition count, database capacity and runtime settings
before scaling.

## 8.3 Partition key selection

The documented key is payer `accountId`.

This means events for the same account are routed to the same partition,
preserving their order within that partition.

The choice must reflect the business invariant:

-   Use `accountId` if all account operations require account-level
    order.
-   Use `paymentId` if only events for one payment require ordering.
-   Avoid random keys if related events must be ordered.

Kafka does not guarantee ordering across different partitions.

## 8.4 Offset management

Kafka consumer offsets represent the consumer group's committed progress
for each partition.

Important terms:

  -----------------------------------------------------------------------
  Term                                Meaning
  ----------------------------------- -----------------------------------
  Consumer position                   Next offset the current consumer
                                      will return from its local fetch
                                      position

  Committed offset                    Durable group checkpoint used after
                                      restart/rebalance

  Log end offset                      Next offset at the end of the
                                      partition log

  Consumer lag                        Difference between the log end
                                      offset and committed progress,
                                      subject to the monitoring
                                      convention
  -----------------------------------------------------------------------

KafkaShield uses manual acknowledgement. The consumer acknowledges only
after the business database transaction commits or after failure routing
has been confirmed.

**Why not acknowledge immediately after polling?** If the consumer
acknowledges first and then crashes before the database update, Kafka
may not redeliver the record. The business effect can be lost.

**Why can duplicates still occur?** If the database commits but the
offset commit fails, Kafka may redeliver the record. The inbox and
ledger uniqueness constraints make the business operation idempotent.

## 8.5 Consumer business transaction

The documented `PaymentProcessingService` transaction contains:

1.  Atomic inbox claim for `eventId`.
2.  Duplicate check.
3.  Ledger/business operation.
4.  Inbox status update to `SUCCESS`.
5.  Audit outbox insertion.
6.  Database commit.

The `InboxRepository.claim` implementation uses an atomic upsert with a
condition that prevents an already successful/replayed event from being
claimed again.

A unique `(event_id, entry_type)` ledger constraint provides a second
guard against duplicate financial effects.

## 8.6 Consumer failure classification

  -----------------------------------------------------------------------
  Failure class           Example                 Handling
  ----------------------- ----------------------- -----------------------
  Transient application   Temporary downstream    Retry according to
  dependency              timeout                 policy

  Infrastructure outage   PostgreSQL unavailable  Do not acknowledge;
                                                  back off / pause as
                                                  configured

  Permanent payload issue Invalid JSON or         Route to DLT after
                          required field missing  confirmed publish

  Permanent business      Invalid account or      Record business
  rejection               business rule           rejection / route
                                                  according to policy

  Unexpected exception    Unclassified processing Preserve exception
                          defect                  details, alert and
                                                  apply safe recovery
                                                  policy
  -----------------------------------------------------------------------

A database outage is not treated as an ordinary poison-message failure.
Sending every record to DLT during a broad database outage would hide
the actual infrastructure incident and create unnecessary recovery work.

## 8.7 Backpressure and consumer control

`ConsumerControlService` and `LagService` support operational visibility
and pause/resume control.

When downstream capacity is constrained:

-   Monitor lag and processing latency.
-   Pause consumption where appropriate.
-   Avoid unbounded in-memory buffering.
-   Protect database connection pools.
-   Resume after the dependency recovers.
-   Scale only after verifying that the database and downstream systems
    can sustain the added concurrency.

## 8.8 Consumer KPIs

-   Records consumed/sec.
-   Records processed successfully/sec.
-   Processing latency p50/p95/p99.
-   Consumer lag by group and partition.
-   Duplicate event count.
-   Retry count and retry success rate.
-   DLT count and oldest DLT age.
-   Database transaction latency and failures.
-   Rebalance count and consumer availability.

------------------------------------------------------------------------

# 9. Retry, recovery and Dead Letter Topic

## 9.1 Topics

The documented retry topology is:

  Topic                           Intended role
  ------------------------------- ----------------------------------------
  `payment-events`                Main payment event stream
  `payment-events-retry-1s`       First retry tier
  `payment-events-retry-5s`       Second retry tier
  `payment-events-retry-30s`      Third retry tier
  `payment-events-dlt`            Permanently failed or exhausted events
  `payment-audit-events`          Asynchronous lifecycle/audit events
  `payment-notification-events`   Notification/alert events where used

Actual topic creation and topic settings are managed through the
infrastructure scripts and Compose configuration. Confirm the current
topic-init script before changing names or partition counts.

## 9.2 Retry workflow

``` mermaid
flowchart TD
    A[Consumer receives event] --> B[Process event]
    B -->|Success| C[Commit DB transaction and acknowledge]
    B -->|Transient error| D[Classify exception]
    D --> E[Publish to next retry tier / delayed retry]
    E --> F{Retry publish confirmed?}
    F -->|No| G[Do not acknowledge source; surface routing failure]
    F -->|Yes| H[Acknowledge source record]
    H --> I[Retry consumer receives event when due]
    I --> B
    B -->|Retry exhausted| J[Publish to DLT]
    B -->|Permanent error| J
    J --> K{DLT publish confirmed?}
    K -->|No| G
    K -->|Yes| L[Acknowledge source record]
    L --> M[Recovery service registers DLT record]
    M --> N[Operator investigates and authorizes replay]
```

The implementation documents `Acknowledgment.nack(Duration)` for delayed
retry behavior on a dedicated listener container, plus retry tiers and
DLT routing. Review the listener container configuration and error
handling before changing retry semantics.

## 9.3 Blocking versus non-blocking retries

  -----------------------------------------------------------------------
  Strategy                Advantage               Trade-off
  ----------------------- ----------------------- -----------------------
  Blocking/in-place retry Preserves partition     A single slow record
                          order because later     can stall its partition
                          records wait            

  Non-blocking retry      Main partition can      Later events can
  topic                   continue; better        overtake the failed
                          throughput isolation    event

  Per-account             Can preserve ordering   More state,
  parking/sequence        for a business key      coordination and
  control                 while isolating         operational complexity
                          failures                
  -----------------------------------------------------------------------

**Ordering warning:** If event E1 for an account fails and is moved to a
delayed retry topic, E2 may be processed before E1. Retry topics
therefore change ordering semantics. If strict account-level order is
mandatory, use blocking partition retries or an explicit per-account
sequencing/parking design.

## 9.4 DLT record content

Preserve enough metadata to diagnose and safely replay the original
event:

-   Original payload.
-   Original topic, partition and offset.
-   Original key.
-   `eventId`, `paymentId` and `correlationId`.
-   Exception class and sanitized error message.
-   Retry count and retry tier.
-   First failure and last failure timestamps.
-   Consumer group / source service.
-   Replay state and replay audit identity.

Do not put secrets or sensitive payment information in exception
headers.

## 9.5 DLT publishing safety

A source record must not be acknowledged merely because the application
attempted to send it to DLT. It must only be acknowledged after the
recovery destination confirms the publish.

If retry/DLT publication cannot be confirmed, the source record remains
unacknowledged and a `RoutingFailedException` is surfaced by the
documented design.

## 9.6 Replay workflow

1.  Operator searches the DLT record.
2.  Operator reviews original payload, exception and retry history.
3.  Operator fixes the underlying issue or confirms that replay is safe.
4.  Authorized user invokes replay API.
5.  Recovery service records the replay request and actor.
6.  Original event is published to the main topic with the same
    `eventId`.
7.  Consumer processes it through the Inbox Pattern.
8.  Replay outcome is recorded and visible in tracking history.

Replay is not a mechanism to bypass validation or idempotency.

------------------------------------------------------------------------

# 10. Message tracking and audit

## 10.1 Why offsets alone are insufficient

Kafka offsets answer a transport-level question: how far a consumer
group has progressed in a partition.

They do not, by themselves, answer every business-level question:

-   Was payment `pay-10001` accepted?
-   Was it published?
-   Did a consumer begin processing it?
-   Did the database transaction commit?
-   Was it retried?
-   Which exception occurred?
-   Was it sent to DLT?
-   Who replayed it?
-   What happened after replay?

KafkaShield therefore combines Kafka metadata with application-level
event lifecycle tracking.

## 10.2 Audit separation

The consumer transaction inserts an `audit_outbox` record together with
the business update and inbox status. An asynchronous relay publishes
the audit event to `payment-audit-events`.

The Tracking Service consumes these events and updates its own
projection and history tables.

This avoids making the Tracking Service a synchronous dependency of the
critical payment transaction.

## 10.3 Example lifecycle

``` mermaid
stateDiagram-v2
    [*] --> ACCEPTED
    ACCEPTED --> PUBLISHED
    PUBLISHED --> RECEIVED
    RECEIVED --> PROCESSING
    PROCESSING --> SUCCESS
    PROCESSING --> RETRY_PENDING
    RETRY_PENDING --> PROCESSING
    PROCESSING --> DLT
    DLT --> REPLAY_REQUESTED
    REPLAY_REQUESTED --> REPLAYED
    REPLAYED --> SUCCESS
```

This diagram is a conceptual lifecycle. Actual persisted status values
and transitions are defined by the implementation.

## 10.4 Search and history

The tracking API supports lookup by event ID, event history, status,
failed messages, DLT records, lag and statistics.

Tracking is eventually consistent because it is updated asynchronously
from audit events. A brief delay between business commit and tracking
visibility is expected.

A crash/redelivery can result in duplicate operational history events
unless the tracking projection applies its own deduplication key. Do not
treat the tracking history as a financial ledger.

------------------------------------------------------------------------

# 11. Notification and observability

## 11.1 Observability layers

  --------------------------------------------------------------------------
  Layer                   Tool / mechanism           Purpose
  ----------------------- -------------------------- -----------------------
  Metrics                 Micrometer                 Instrument application
                                                     behavior

  Metrics storage         Prometheus                 Scrape and retain
                                                     time-series metrics

  Dashboards              Grafana                    Visualize throughput,
                                                     lag, failures and
                                                     health

  Traces                  OpenTelemetry-compatible   Follow request/event
                          tracing / Jaeger           execution across
                                                     services

  Logs                    Structured JSON + MDC      Search by eventId,
                                                     correlationId and
                                                     traceId

  Kafka inspection        Kafka UI / Admin API       Inspect topics,
                                                     partitions and consumer
                                                     groups

  Business tracking       Tracking Service           Search event lifecycle
                                                     and failure history

  Alert evaluation        Notification Service       Evaluate conditions and
                                                     deduplicate incidents
  --------------------------------------------------------------------------

## 11.2 Correlation and trace propagation

The producer generates or propagates a `correlationId` and trace
context. These values are carried in Kafka headers and restored by
downstream consumers.

Recommended log fields:

``` json
{
  "timestamp": "2026-11-29T08:00:00Z",
  "level": "INFO",
  "service": "payment-consumer-service",
  "eventId": "evt-7d1b7d8e",
  "correlationId": "corr-9b4c",
  "traceId": "trace-123",
  "topic": "payment-events",
  "partition": 2,
  "offset": 1024,
  "status": "SUCCESS"
}
```

This is a representative structured log, not a claim that every current
log line has exactly this schema.

## 11.3 Important operational metrics

  -----------------------------------------------------------------------
  Metric                  Meaning                 Operational response
  ----------------------- ----------------------- -----------------------
  Consumer lag            Records behind the log  Check throughput,
                          end offset              partition assignment
                                                  and dependencies

  Producer publish        Failed send attempts    Inspect broker
  failures                                        availability, ISR and
                                                  network

  Outbox age              Age of oldest           Inspect relay health
                          unpublished outbox      and Kafka connectivity
                          event                   

  Processing latency      Time spent in business  Profile DB and
                          processing              downstream calls

  Retry volume            Number of records       Check transient
                          entering retry tiers    dependency failures

  DLT count / age         Failed records awaiting Triage, fix cause and
                          investigation           replay safely

  Rebalance count         Consumer-group          Check crashes, poll
                          reassignment activity   interval and deployment
                                                  churn

  DB connection           Database pool pressure  Tune pool and consumer
  utilization                                     concurrency

  Under-replicated        Replication health      Restore broker/replica
  partitions                                      health
  -----------------------------------------------------------------------

## 11.4 Consumer lag example

If the producer publishes 10,000 records/sec and consumers complete
6,000 records/sec, backlog grows by approximately 4,000 records/sec.

After 60 seconds, the backlog increases by approximately 240,000
records, assuming the rates remain constant and ignoring retention,
partition movement and other effects.

Do not scale consumers blindly. First identify whether the bottleneck is
CPU, database throughput, external calls, partition count, rebalances or
consumer configuration.

## 11.5 Alert deduplication

`AlertStateMachine` is documented as the mechanism that prevents
repeated notifications for the same active incident and supports
recovery notifications.

Notification quality should be measured by time to detect, time to
acknowledge and time to recover---not simply the number of alerts
emitted.

------------------------------------------------------------------------

# 12. Low-Level Design (LLD)

## 12.1 Producer LLD

``` mermaid
classDiagram
    class PaymentSubmissionService {
      +submitPayment(request, idempotencyKey)
    }
    class PaymentCommandService {
      +createPaymentAndOutbox(request)
    }
    class OutboxRelay {
      +publishPendingEvents()
    }
    class BulkJobRunner {
      +submitBulkJob(request)
      +runJob(jobId)
    }
    PaymentSubmissionService --> PaymentCommandService
    PaymentCommandService --> OutboxRelay : durable outbox rows
    BulkJobRunner --> PaymentCommandService
```

**Transaction boundary:** `PaymentCommandService` persists payment,
outbox and idempotency data in one producer database transaction.

**Concurrency:** multiple relay instances can claim separate rows using
`FOR UPDATE SKIP LOCKED`.

**Recovery:** rows not marked published remain eligible for a later
relay attempt.

## 12.2 Consumer LLD

``` mermaid
classDiagram
    class PaymentEventProcessor {
      +onMessage(record, acknowledgment)
      +validateAndRoute(record)
    }
    class PaymentProcessingService {
      +process(event)
    }
    class InboxRepository {
      +claim(eventId)
    }
    class FailureHandler {
      +handleFailure(record, exception)
    }
    class ExceptionClassifier {
      +classify(exception)
    }
    class AuditOutboxRelay {
      +publishPendingAuditEvents()
    }
    class LagService {
      +getLag()
    }
    class ConsumerControlService {
      +pause()
      +resume()
      +status()
    }
    PaymentEventProcessor --> PaymentProcessingService
    PaymentEventProcessor --> FailureHandler
    FailureHandler --> ExceptionClassifier
    PaymentProcessingService --> InboxRepository
    PaymentProcessingService --> AuditOutboxRelay
    PaymentEventProcessor --> LagService
    PaymentEventProcessor --> ConsumerControlService
```

**Transaction boundary:** `PaymentProcessingService` owns the local
database transaction containing inbox claim, ledger update, inbox
success and audit outbox insertion.

**Offset boundary:** the listener acknowledges after that transaction
completes.

**Duplicate behavior:** an already completed event is treated as a
duplicate delivery and must not reapply the business effect.

## 12.3 Recovery LLD

``` mermaid
classDiagram
    class DltListener {
      +onDltRecord(record)
    }
    class DltRepository {
      +saveDltRecord(record)
      +findByEventId(eventId)
    }
    class ReplayController {
      +replay(eventId)
      +bulkReplay(request)
    }
    class ReplayService {
      +replay(eventId, actor)
      +recordReplayAudit()
    }
    DltListener --> DltRepository
    ReplayController --> ReplayService
    ReplayService --> DltRepository
```

Recovery owns DLT registration, authorization checks, replay state and
administrative audit.

## 12.4 Tracking LLD

``` mermaid
classDiagram
    class AuditEventListener {
      +onAuditEvent(event)
    }
    class TrackingWriter {
      +apply(event)
    }
    class MessageQueryRepository {
      +findByEventId(eventId)
      +search(criteria)
      +findHistory(eventId)
    }
    class MessageController {
      +getMessage(eventId)
      +getHistory(eventId)
      +search(criteria)
    }
    AuditEventListener --> TrackingWriter
    MessageController --> MessageQueryRepository
```

Tracking is a read-optimized projection and is eventually consistent
with the business transaction.

## 12.5 Notification LLD

``` mermaid
classDiagram
    class AlertEvaluator {
      +evaluateRules()
    }
    class AlertStateMachine {
      +openIncident(key)
      +resolveIncident(key)
    }
    class PrometheusMetricSource {
      +readMetrics()
    }
    class KafkaMetricSource {
      +readKafkaHealth()
    }
    AlertEvaluator --> AlertStateMachine
    AlertEvaluator --> PrometheusMetricSource
    AlertEvaluator --> KafkaMetricSource
```

The notification service evaluates conditions, deduplicates active
incidents and emits notifications through configured adapters.

------------------------------------------------------------------------

# 13. Microservice component catalogue --- six dimensions

The following six dimensions are used for every service:

1.  Primary Purpose & Key Responsibilities
2.  Measuring Success (KPIs)
3.  Data Flow, Response Times & Failure Impact
4.  Technologies, Advantages & Limitations
5.  Scalability & Performance Targets
6.  Security, Reliability & Compliance

The numerical targets below are **proposed initial SLOs for capacity
planning**, not measured benchmark results. Replace them with observed
values after repeatable load testing.

## 13.1 Payment Producer Service

### 1. Primary Purpose & Key Responsibilities

-   Accept payment commands over REST.
-   Validate required fields and business constraints.
-   Enforce client API idempotency using `Idempotency-Key`.
-   Generate payment ID, event ID and correlation ID.
-   Persist payment and outbox record atomically.
-   Publish pending outbox records to Kafka.
-   Configure producer acknowledgement, retries, idempotence and
    batching.
-   Capture publish confirmation and failure details.
-   Support bulk submission through an asynchronous job model.

Key implementation components:

  -----------------------------------------------------------------------
  Component                           Responsibility
  ----------------------------------- -----------------------------------
  `PaymentSubmissionService`          API-level idempotency and request
                                      handling

  `PaymentCommandService`             Transactional payment, outbox and
                                      idempotency persistence

  `OutboxRelay`                       Claims and publishes pending outbox
                                      events

  `BulkJobRunner`                     Executes bulk submission
                                      asynchronously
  -----------------------------------------------------------------------

### 2. Measuring Success (KPIs)

-   Payment API acceptance rate.
-   API validation failure rate.
-   Duplicate idempotency-key hit rate.
-   Outbox pending count.
-   Oldest pending outbox age.
-   Outbox publish success/failure rate.
-   Kafka acknowledgement latency.
-   Producer throughput.
-   Bulk job completion/failure rate.

### 3. Data Flow, Response Times & Failure Impact

**Flow:** REST request → validation → idempotency check → producer DB
transaction → HTTP `202` → outbox relay → Kafka acknowledgement → outbox
published state.

**Response-time budget (proposed):**

  -----------------------------------------------------------------------
  Operation                                                Initial target
  ------------------------------ ----------------------------------------
  Payment API acceptance,                                   p95 \< 300 ms
  excluding asynchronous Kafka   
  delivery                       

  Outbox polling/claim cycle                     100--500 ms configurable

  Kafka publish acknowledgement             p95 \< 100 ms under a defined
                                                  local/load-test profile
  -----------------------------------------------------------------------

Actual values depend on hardware, database durability settings, broker
placement, network and load.

**Failure impact:**

-   Kafka unavailable: payment remains accepted and outbox remains
    pending.
-   Producer process stops: relay resumes pending rows after restart.
-   Duplicate API request: existing idempotent result is returned.
-   Kafka accepted but outbox update failed: event can be published
    again; consumer deduplication protects business correctness.

### 4. Technologies, Advantages & Limitations

**Technologies:** Spring Boot, Spring Web, PostgreSQL, Spring
transaction management, Spring Kafka, Kafka producer idempotence, outbox
relay and JDBC/JPA persistence.

**Advantages:**

-   Durable acceptance independent of immediate Kafka availability.
-   Clear separation between command acceptance and event publication.
-   Horizontal relay scaling with row claiming.
-   Client-level and producer-level duplicate protection.

**Limitations:**

-   Outbox relay introduces publication delay.
-   Database row locking and polling must be tuned.
-   Kafka producer idempotence does not prevent duplicate client
    business requests.
-   Outbox tables require retention and cleanup policies.
-   Producer JWT protection is not yet implemented in the current
    documented repository state.

### 5. Scalability & Performance Targets

-   Keep API instances stateless.
-   Scale outbox relay instances using `SKIP LOCKED`.
-   Index pending status and scheduling columns.
-   Use bounded bulk jobs rather than holding an HTTP connection for a
    million events.
-   Tune batch size, linger and compression through measurements.
-   Initial target: sustain the agreed business arrival rate while
    keeping oldest outbox age within the publication SLO.
-   Do not publish a throughput number until it has been measured.

### 6. Security, Reliability & Compliance

-   Validate all incoming fields and amounts.
-   Do not log full account/card-like identifiers.
-   Externalize credentials and signing keys.
-   Enforce API idempotency.
-   Keep payment and outbox writes in one transaction.
-   Use TLS and authenticated client identity before production
    deployment.
-   Apply least privilege to database and Kafka credentials.
-   Keep auditable records for payment acceptance and administrative
    operations.
-   Assess applicable financial-services, privacy and retention
    requirements before production use.

## 13.2 Payment Consumer Service

### 1. Primary Purpose & Key Responsibilities

-   Consume payment events from Kafka.
-   Use consumer groups and partition assignment for parallel
    processing.
-   Validate event envelope and business payload.
-   Process payment/ledger effects transactionally.
-   Claim event IDs through the Inbox Pattern.
-   Prevent duplicate business effects.
-   Acknowledge records only after safe completion.
-   Classify failures and route retry/DLT events.
-   Publish audit events through an audit outbox.
-   Expose lag and consumer pause/resume controls.

Key implementation components:

  ------------------------------------------------------------------------
  Component                           Responsibility
  ----------------------------------- ------------------------------------
  `PaymentEventProcessor`             Parses, validates, processes and
                                      routes records

  `PaymentProcessingService`          Transactional inbox, ledger and
                                      audit-outbox operation

  `InboxRepository.claim`             Atomic duplicate-safe event claim

  `FailureHandler`                    Retry tiers and DLT routing

  `ExceptionClassifier`               Transient/permanent/infrastructure
                                      classification

  `AuditOutboxRelay`                  Publishes committed audit records

  `LagService`                        Exposes consumer lag

  `ConsumerControlService`            Pause/resume and consumer state
  ------------------------------------------------------------------------

### 2. Measuring Success (KPIs)

-   Consumer records/sec.
-   Successful business transactions/sec.
-   Consumer lag per partition.
-   End-to-end event processing latency.
-   p95/p99 processing latency.
-   Duplicate delivery count.
-   Retry rate.
-   DLT rate.
-   Database transaction failure rate.
-   Rebalance frequency.
-   Time to recover after consumer restart.

### 3. Data Flow, Response Times & Failure Impact

**Flow:** Kafka poll → parse/validate → inbox claim → ledger update →
inbox success + audit outbox → DB commit → offset acknowledgement →
asynchronous audit publication.

**Response-time budget (proposed):**

  -----------------------------------------------------------------------
  Operation                                                Initial target
  ------------------------------ ----------------------------------------
  Consumer processing               p95 \< 200 ms for local test workload
  transaction                    

  Audit outbox publication delay                         p95 \< 5 seconds

  Consumer lag alert evaluation               30--60 seconds configurable
  -----------------------------------------------------------------------

These are starting objectives, not measured claims.

**Failure impact:**

-   Consumer crash before DB commit: record is redelivered.
-   Crash after DB commit but before offset commit: record is
    redelivered; inbox prevents duplicate business effect.
-   Database outage: no successful business commit; source record is not
    acknowledged; lag increases.
-   Retry/DLT destination failure: source record must not be
    acknowledged as recovered.
-   Slow downstream processing: lag increases and requires
    backpressure/capacity analysis.

### 4. Technologies, Advantages & Limitations

**Technologies:** Spring Kafka listener containers, manual
acknowledgement, PostgreSQL, JDBC/JPA transaction handling, inbox and
ledger constraints, Micrometer and Kafka Admin APIs.

**Advantages:**

-   At-least-once delivery with duplicate-safe business processing.
-   Per-partition ordering on the main topic.
-   Independent consumer-group scaling.
-   Explicit error classification.
-   Operational pause/resume controls.

**Limitations:**

-   Consumer throughput is constrained by partition count and downstream
    capacity.
-   Database transaction per record can limit throughput.
-   Non-blocking retry topics can break ordering.
-   Tracking is asynchronous and eventually consistent.
-   A single hot account key can create a hot partition.

### 5. Scalability & Performance Targets

-   Scale consumer instances up to the number of useful partitions.
-   Tune concurrency, `max.poll.records`, poll interval and database
    pool together.
-   Use batch processing only where transaction and failure semantics
    are well defined.
-   Use partition keys aligned with ordering requirements.
-   Monitor hot partitions and uneven key distribution.
-   Initial objective: keep sustained consumer throughput above the
    normal producer arrival rate, with enough headroom for bursts.
-   Define lag recovery time from measured peak traffic and processing
    capacity.

### 6. Security, Reliability & Compliance

-   Validate message schema and required fields.
-   Treat Kafka payloads and headers as untrusted input.
-   Mask sensitive payment information in logs and DLT metadata.
-   Use least-privilege Kafka ACLs and database roles.
-   Keep inbox, ledger and audit-outbox operations transactionally
    consistent.
-   Protect consumer administration endpoints.
-   Retain audit evidence according to business and regulatory policy.
-   Do not claim exactly-once across PostgreSQL and Kafka.

## 13.3 Retry & Recovery Service

### 1. Primary Purpose & Key Responsibilities

-   Consume and register DLT records.
-   Persist original event and failure metadata.
-   Expose event-level and bulk replay operations.
-   Enforce role-based access for replay.
-   Record operator identity, reason and replay timestamp.
-   Preserve original event ID and correlation context.
-   Prevent uncontrolled replay loops.
-   Track replay outcome.

Key components: `DltListener`, `DltRepository`, `ReplayService`,
`ReplayController`.

### 2. Measuring Success (KPIs)

-   Open DLT count.
-   Oldest DLT event age.
-   DLT registration latency.
-   Replay request count.
-   Replay success/failure rate.
-   Time from DLT arrival to triage.
-   Number of replay attempts per event.
-   Unauthorized replay attempts.

### 3. Data Flow, Response Times & Failure Impact

**Flow:** DLT topic → DLT listener → recovery database → operator search
→ authorization → replay request → main topic publication → replay
audit.

**Response-time budget (proposed):**

-   DLT registration p95 \< 1 second after record delivery under the
    defined local workload.
-   Single replay API p95 \< 500 ms to validate and accept the replay
    request, excluding downstream processing.
-   Bulk replay is asynchronous and rate-limited.

**Failure impact:**

-   Recovery database unavailable: DLT record should remain
    unacknowledged until registration succeeds.
-   Kafka unavailable during replay: replay request remains
    pending/failed with an auditable state.
-   Duplicate replay request: replay controls and consumer idempotency
    prevent duplicate financial effect.
-   Unfixed root cause: repeated replay can increase failure volume;
    require operator review.

### 4. Technologies, Advantages & Limitations

**Technologies:** Spring Boot REST, Spring Kafka DLT listener,
PostgreSQL, Spring Security/JWT and Kafka producer.

**Advantages:**

-   Separates operational recovery from payment processing.
-   Preserves failure evidence.
-   Provides controlled replay and operator audit.
-   Makes DLT a managed workflow rather than an ignored queue.

**Limitations:**

-   Replay does not guarantee success if the original defect remains.
-   DLT storage needs retention and payload-protection policies.
-   Bulk replay can overload the main topic.
-   Replay order may differ from original event order.

### 5. Scalability & Performance Targets

-   Scale DLT listener replicas within partition limits.
-   Index event ID, status and failure timestamp.
-   Paginate DLT search.
-   Rate-limit bulk replay.
-   Apply bounded replay concurrency.
-   Initial target: DLT registration should not become the bottleneck
    for the configured DLT partition throughput.
-   Monitor oldest untriaged DLT age.

### 6. Security, Reliability & Compliance

-   Replay requires `ADMIN` or `OPERATOR`; bulk replay is restricted to
    `ADMIN` in the documented design.
-   Record every replay action in `admin_audit_log`.
-   Validate replay reason and event state.
-   Mask sensitive payload fields.
-   Protect replay endpoints from mass invocation.
-   Preserve original event identity and failure metadata.
-   Apply retention and access policies to failed payment payloads.

## 13.4 Message Tracking Service

### 1. Primary Purpose & Key Responsibilities

-   Consume asynchronous audit events.
-   Maintain a query-optimized message lifecycle projection.
-   Append processing history.
-   Search by event ID, payment ID, correlation ID, status and time.
-   Expose failed/DLT event queries and operational statistics.
-   Support pagination and sorting.
-   Provide event-level troubleshooting context.

Key components: `AuditEventListener`, `TrackingWriter`,
`MessageQueryRepository`, `MessageController`.

### 2. Measuring Success (KPIs)

-   Audit consumer lag.
-   Audit event ingestion rate.
-   Tracking projection delay.
-   Query p95/p99 latency.
-   Search error rate.
-   Duplicate audit event rate.
-   History completeness.
-   Database storage growth.

### 3. Data Flow, Response Times & Failure Impact

**Flow:** `payment-audit-events` → audit listener → tracking writer →
tracking DB → query API.

**Response-time budget (proposed):**

-   Event search p95 \< 300 ms for indexed, paginated queries.
-   History query p95 \< 500 ms for bounded history.
-   Tracking projection delay p95 \< 5 seconds under normal load.

**Failure impact:**

-   Tracking DB unavailable: tracking consumer lag increases; business
    payment processing should continue.
-   Audit event redelivery: projection should be idempotent where
    possible.
-   Large unbounded query: can affect database performance; pagination
    and query limits are mandatory.

### 4. Technologies, Advantages & Limitations

**Technologies:** Spring Boot, Spring Kafka, PostgreSQL, indexed query
repository and REST APIs.

**Advantages:**

-   Operators can search by business event ID.
-   Operational history is decoupled from payment transaction.
-   Query model can be optimized independently.
-   Audit events provide cross-service lifecycle visibility.

**Limitations:**

-   Tracking is eventually consistent.
-   Duplicate audit history rows may occur after redelivery unless
    projection-level deduplication is added.
-   It is not the authoritative payment ledger.
-   Retention and partitioning may be needed as history grows.

### 5. Scalability & Performance Targets

-   Scale tracking consumers by audit topic partitions.
-   Index event ID, correlation ID, status and event timestamp.
-   Use cursor/keyset pagination for very large history sets where
    appropriate.
-   Archive old history based on retention policy.
-   Keep tracking APIs read-only.
-   Initial objective: tracking lag remains below the agreed operational
    freshness SLO.

### 6. Security, Reliability & Compliance

-   Apply JWT roles to query APIs.
-   Restrict access to sensitive payload fields.
-   Mask account and payment identifiers in logs.
-   Enforce page-size limits.
-   Audit privileged searches where required.
-   Define data retention and deletion policies.
-   Do not expose internal stack traces through public APIs.

## 13.5 Notification Service

### 1. Primary Purpose & Key Responsibilities

-   Read application and Kafka health metrics.
-   Evaluate configurable alert rules.
-   Detect lag, failure spikes, DLT growth and infrastructure issues.
-   Maintain alert state.
-   Deduplicate repeated notifications for an active incident.
-   Emit recovery notifications when conditions clear.
-   Persist alert history.

Key components: `AlertEvaluator`, `AlertStateMachine`,
`PrometheusMetricSource`, `KafkaMetricSource` and notifier adapters.

### 2. Measuring Success (KPIs)

-   Mean time to detect (MTTD).
-   Mean time to acknowledge (MTTA).
-   Mean time to recover (MTTR).
-   Alert delivery success rate.
-   Duplicate alert suppression rate.
-   False-positive rate.
-   Alert evaluation duration.
-   Active incident age.

### 3. Data Flow, Response Times & Failure Impact

**Flow:** Prometheus/Kafka metrics → metric sources → alert evaluator →
alert state machine → notification adapter → alert history.

**Response-time budget (proposed):**

-   Critical alert detection within 1--2 minutes for continuously
    breached conditions.
-   Alert deduplication should happen before delivery.
-   Recovery notification should follow the configured clear threshold.

**Failure impact:**

-   Prometheus unavailable: metric-dependent alerts may not fire or
    clear; monitoring source health must itself be alerted.
-   Notification provider unavailable: retain/retry notification
    delivery according to adapter policy.
-   Alert state database unavailable: alert history and deduplication
    state may be delayed.

### 4. Technologies, Advantages & Limitations

**Technologies:** Spring Boot, Prometheus metrics, Kafka Admin
client/metrics source, PostgreSQL alert state and notifier adapters.

**Advantages:**

-   Centralized operational incident evaluation.
-   Alert deduplication.
-   Recovery notifications.
-   Configurable thresholds.

**Limitations:**

-   Alert quality depends on metric quality and threshold tuning.
-   Missing telemetry can produce blind spots.
-   External notification delivery depends on provider availability.
-   Metrics-based alerts do not replace distributed tracing or
    business-level tracking.

### 5. Scalability & Performance Targets

-   Keep rule evaluation bounded and efficient.
-   Avoid one expensive Prometheus query per event.
-   Evaluate metrics at configurable intervals.
-   Scale notification delivery workers separately from rule evaluation
    where needed.
-   Initial objective: alert evaluation completes within the configured
    interval without overlapping executions.

### 6. Security, Reliability & Compliance

-   Protect alert rule mutation APIs.
-   Restrict alert history to authorized users.
-   Store notification credentials in secret management/environment
    configuration.
-   Avoid including sensitive payment payloads in notifications.
-   Audit rule changes and administrative actions.
-   Monitor telemetry-source availability.

------------------------------------------------------------------------

# 14. Kafka topic, partition and ordering strategy

## 14.1 Topic topology

``` mermaid
flowchart LR
    Producer[Producer / Outbox Relay] --> Main[(payment-events)]
    Main --> Consumer[Payment Consumer]
    Consumer --> R1[(payment-events-retry-1s)]
    R1 --> Consumer
    Consumer --> R5[(payment-events-retry-5s)]
    R5 --> Consumer
    Consumer --> R30[(payment-events-retry-30s)]
    R30 --> Consumer
    Consumer --> DLT[(payment-events-dlt)]
    DLT --> Recovery[Retry & Recovery]
    Consumer --> Audit[(payment-audit-events)]
    Audit --> Tracking[Message Tracking]
```

## 14.2 Partition strategy

Partition count must be selected from expected throughput, consumer
parallelism, key distribution and operational overhead.

More partitions can increase parallelism but also increase:

-   Broker metadata and file-handle overhead.
-   Consumer assignment complexity.
-   Rebalance work.
-   Open connections and resource usage.
-   Operational cost.

Partition count should not be increased casually after production
traffic begins. Increasing partitions can change key-to-partition
mapping and affect ordering assumptions for existing keys.

## 14.3 Replication and durability

The Compose cluster profile documents:

-   Three Kafka brokers in KRaft combined broker/controller mode.
-   Replication factor 3.
-   `min.insync.replicas=2`.
-   Producer `acks=all`.
-   Unclean leader election disabled.

This is suitable for a local failure demonstration, not a complete
production Kafka topology. Production deployments should use dedicated
controllers, secured listeners, tested broker storage, capacity planning
and an operational recovery design.

## 14.4 Retention

Retention must be configured by topic according to replay, audit and
compliance requirements.

-   Main topic: enough retention for normal consumer outages and planned
    replay windows.
-   Retry topics: enough retention to cover delay and recovery.
-   DLT: longer retention for investigation and controlled replay.
-   Audit topic: retention aligned with tracking recovery and audit
    policy.

Retention values should be set in infrastructure configuration and
reviewed with data volume and storage capacity.

------------------------------------------------------------------------

# 15. Database and transaction design

## 15.1 Producer database

Logical data responsibilities:

-   Payment command/business records.
-   Outbox events.
-   API idempotency keys.
-   Bulk job state where applicable.

The payment, outbox and idempotency records must commit in one
transaction.

## 15.2 Consumer database

Logical data responsibilities:

-   Inbox/message processing claims.
-   Payment ledger entries.
-   Consumer-side business state.
-   Audit outbox.

The business ledger effect and inbox success state must commit together.

A unique event/entry constraint is a second defense against duplicate
effects.

## 15.3 Recovery database

Logical data responsibilities:

-   DLT record metadata and payload reference/content.
-   Replay requests and outcomes.
-   Administrative audit log.

## 15.4 Tracking database

Logical data responsibilities:

-   Current message tracking projection.
-   Processing history.
-   Retry history.
-   DLT/replay visibility as projected from audit events.

## 15.5 Notification database

Logical data responsibilities:

-   Alert rules.
-   Active alert state.
-   Alert history and notification delivery status.

## 15.6 Why not a distributed transaction?

A single ACID transaction across Kafka and multiple PostgreSQL service
databases would couple independent services and complicate availability.

KafkaShield instead uses local transactions plus durable event
publication and idempotent consumers. This is a practical
distributed-systems trade-off: duplicates can happen at transport
boundaries, but duplicate business effects are prevented.

------------------------------------------------------------------------

# 16. Reliability guarantees and failure semantics

  -----------------------------------------------------------------------
  Scenario                Expected behavior       Correctness mechanism
  ----------------------- ----------------------- -----------------------
  Producer crashes before Request is not accepted PostgreSQL transaction
  DB commit               as committed            rollback

  Producer crashes after  Outbox remains pending  Transactional Outbox
  DB commit                                       

  Kafka unavailable       Outbox publication is   Durable outbox and
                          delayed                 relay retry

  Kafka accepted but      Duplicate publish       Consumer Inbox
  relay state update      possible                
  failed                                          

  Consumer crashes before Record redelivered      No premature offset
  DB commit                                       acknowledgement

  Consumer crashes after  Record may redeliver    Inbox and unique ledger
  DB commit                                       constraint

  Database unavailable    No business commit; lag Do not acknowledge
                          increases               

  Temporary downstream    Retry according to      Retry tiers/backoff
  error                   classification          

  Permanent malformed     DLT after confirmed     DLT routing
  event                   publication             

  DLT publish unavailable Do not acknowledge      Confirmed recovery
                          source as recovered     publish

  Tracking unavailable    Tracking lag increases  Asynchronous audit
                                                  separation

  Consumer group member   Partition reassignment  Kafka consumer-group
  lost                                            protocol

  Replay requested twice  Duplicate event may be  Replay audit and
                          delivered               idempotent consumer
  -----------------------------------------------------------------------

### Delivery semantics

-   Kafka producer idempotence protects against duplicate writes caused
    by producer retries within the producer protocol.
-   Transactional Outbox protects the database-to-Kafka publication
    intent.
-   At-least-once delivery means duplicate delivery is possible.
-   Inbox/idempotency protects the business effect.
-   Kafka transactions can provide exactly-once semantics for supported
    Kafka read-process-write flows, but they do not automatically
    include a PostgreSQL transaction.
-   KafkaShield therefore documents **at-least-once delivery with
    idempotent business processing**, not global exactly-once
    processing.

------------------------------------------------------------------------

# 17. Security and compliance considerations

## 17.1 Current security design

-   JWT RS256 resource-server validation is documented for consumer,
    recovery, tracking and notification services.
-   Roles: `ADMIN`, `OPERATOR`, `VIEWER`.
-   Secrets are supplied through environment variables.
-   Sensitive/card-like values are masked in logs and DLT error
    metadata.
-   Replay APIs require privileged roles.
-   Bulk replay is restricted to administrators.
-   Administrative replay actions are recorded.

## 17.2 Known security gaps

The current repository documentation identifies the following items as
not implemented:

-   Producer service still trusts an `X-Client-Id` header rather than
    enforcing JWT authentication.
-   Kafka SASL/SCRAM configuration is not provided.
-   Kafka TLS listener examples are not provided.
-   Architecture enforcement tests for security rules are not provided.

Do not deploy this reference configuration with sensitive real payment
data until these gaps are addressed.

## 17.3 Production hardening checklist

-   [ ] JWT authentication and authorization on every externally
    reachable service.
-   [ ] TLS for client-to-service and service-to-service communication.
-   [ ] Kafka TLS and SASL/SCRAM or an enterprise identity mechanism.
-   [ ] Kafka ACLs scoped by service identity and topic/group.
-   [ ] Database credentials scoped per service.
-   [ ] Secrets stored in a secret manager.
-   [ ] Encryption at rest for databases, broker disks and object
    storage.
-   [ ] Sensitive data masking and payload minimization.
-   [ ] Request size and rate limits.
-   [ ] Administrative action audit.
-   [ ] Dependency and container image scanning.
-   [ ] Retention, deletion and backup/restore policies.
-   [ ] Threat modeling and penetration testing.

Compliance depends on deployment, jurisdiction, data handled and
organizational controls. This repository alone does not certify PCI DSS,
SOC 2, ISO 27001 or any regulatory standard.

------------------------------------------------------------------------

# 18. KPIs, SLOs and performance strategy

## 18.1 Proposed service-level objectives

These are initial design targets to guide load testing. They are not
benchmark results and should be revised after measurements.

  -----------------------------------------------------------------------
  Area                                Proposed objective
  ----------------------------------- -----------------------------------
  Producer API                        p95 acceptance latency \< 300 ms
                                      under agreed test load

  Outbox publication                  Oldest pending event age \< 5
                                      seconds in normal operation

  Consumer processing                 p95 local processing transaction \<
                                      200 ms for agreed test payload

  Tracking freshness                  p95 audit-to-projection delay \< 5
                                      seconds

  DLT visibility                      DLT record searchable within 5
                                      seconds after registration

  Critical alerting                   Detect sustained breach within 1--2
                                      minutes

  Recovery                            Define RTO/RPO after infrastructure
                                      and data-volume testing
  -----------------------------------------------------------------------

## 18.2 Performance test matrix

Run repeatable tests at:

-   10,000 events.
-   100,000 events.
-   500,000 events.
-   1,000,000 events.

Compare:

1.  One partition vs multiple partitions.
2.  One consumer vs multiple consumers.
3.  Record listener vs batch listener.
4.  Compression enabled vs disabled.
5.  Different producer batch sizes and linger values.
6.  Different consumer concurrency.
7.  Different database pool sizes.
8.  Normal load vs burst load.
9.  Healthy DB vs injected DB latency.
10. Main-topic throughput vs retry/DLT workload.

Capture:

-   Producer records/sec.
-   Consumer records/sec.
-   End-to-end latency p50/p95/p99.
-   Consumer lag by partition.
-   Error/retry/DLT rate.
-   CPU, heap, GC and thread count.
-   PostgreSQL connection and transaction latency.
-   Kafka broker disk/network utilization.

**Never report theoretical or invented throughput as measured
performance.** Store actual test scripts, environment details, raw
results and run timestamps.

## 18.3 Scaling decision guide

  -----------------------------------------------------------------------
  Symptom                             Investigate before scaling
  ----------------------------------- -----------------------------------
  Lag rising evenly across partitions Consumer CPU, DB throughput,
                                      external dependencies

  One partition has much higher lag   Hot key / skewed partition key

  Frequent rebalances                 Poll processing duration, session
                                      settings, deployment churn

  DB pool exhausted                   Transaction duration, query plans,
                                      concurrency

  Retry backlog growing               Dependency outage or retry policy

  Producer outbox age rising          Relay health, broker availability,
                                      DB locks

  DLT growing suddenly                Bad deployment, schema issue,
                                      downstream failure
  -----------------------------------------------------------------------

------------------------------------------------------------------------

# 19. API overview

The following endpoints are documented by the current repository README.
Confirm exact request/response DTOs and security configuration from the
controller code and Postman collection.

## 19.1 Producer service --- port 8081

  Method   Endpoint                              Purpose
  -------- ------------------------------------- -------------------------------
  POST     `/api/v1/payments`                    Submit one payment
  POST     `/api/v1/payments/bulk`               Start bulk submission
  GET      `/api/v1/payments/bulk/{jobId}`       Query bulk job
  GET      `/api/v1/payments/{id}`               Get payment
  GET      `/api/v1/payments/{id}/events`        Get payment event information
  GET      `/api/v1/payments/producer/metrics`   Producer/outbox metrics

## 19.2 Consumer service --- port 8082

  Method   Endpoint                    Purpose
  -------- --------------------------- --------------------
  POST     `/api/v1/consumer/pause`    Pause consumption
  POST     `/api/v1/consumer/resume`   Resume consumption
  GET      `/api/v1/consumer/status`   Consumer status
  GET      `/api/v1/consumer/lag`      Consumer lag

## 19.3 Tracking service --- port 8084

  Method   Endpoint                               Purpose
  -------- -------------------------------------- -----------------------------------
  GET      `/api/v1/messages/{eventId}`           Current event state
  GET      `/api/v1/messages/{eventId}/history`   Processing history
  GET      `/api/v1/messages/search`              Search with filters
  GET      `/api/v1/messages/status/{status}`     Filter by status
  GET      `/api/v1/messages/failed`              Failed event search
  GET      `/api/v1/messages/dlt`                 DLT event search/projection
  GET      `/api/v1/messages/lag`                 Tracking/consumer lag information
  GET      `/api/v1/messages/statistics`          Message statistics

Pagination uses `page`, `size` and `sort=field,asc|desc` where
supported.

## 19.4 Recovery service --- port 8083

  Method   Endpoint                              Purpose
  -------- ------------------------------------- -------------------
  POST     `/api/v1/messages/{eventId}/replay`   Replay one event
  POST     `/api/v1/messages/dlt/replay/bulk`    Bulk replay
  GET      `/api/v1/dlt`                         Query DLT records

Replay endpoints require privileged roles in the documented security
design.

## 19.5 Notification service --- port 8085

  Method   Endpoint                      Purpose
  -------- ----------------------------- -------------------
  GET      `/api/v1/alerts/rules`        List alert rules
  GET      `/api/v1/alerts/active`       Active alerts
  GET      `/api/v1/alerts/history`      Alert history
  PUT      `/api/v1/alerts/rules/{id}`   Update alert rule

### API routing note

The logical `/api/v1/messages/**` surface is split by service and HTTP
method:

-   GET/search/history/lag/statistics routes are served by Message
    Tracking (`:8084`).
-   POST replay routes are served by Retry & Recovery (`:8083`).

There is no API gateway in the documented current setup. Call the
appropriate service base URL directly.

> OpenAPI/Swagger generation is not yet documented as implemented.

------------------------------------------------------------------------

# 20. Repository structure

``` text
kafka-shield/
├── pom.xml
├── README.md
├── CLAUDE.md
├── docker-compose.yml
├── .env.example
│
├── common/
│   ├── common-events/
│   ├── common-dto/
│   ├── common-exceptions/
│   └── common-observability/
│
├── payment-producer-service/
│   └── src/
│
├── payment-consumer-service/
│   └── src/
│
├── retry-recovery-service/
│   └── src/
│
├── message-tracking-service/
│   └── src/
│
├── notification-service/
│   └── src/
│
├── infrastructure/
│   ├── kafka/
│   ├── postgres/
│   └── ...
│
├── monitoring/
│   ├── prometheus/
│   ├── grafana/
│   └── ...
│
├── architecture/
│   ├── HLD.md
│   ├── LLD.md
│   └── ADR/
│
├── postman/
└── scripts/
```

### Shared modules

  -----------------------------------------------------------------------
  Module                              Purpose
  ----------------------------------- -----------------------------------
  `common-events`                     Shared event contracts,
                                      topic/header constants and event
                                      DTOs

  `common-dto`                        Common request/response DTOs

  `common-exceptions`                 Shared exception and error response
                                      types

  `common-observability`              Shared logging/trace/observability
                                      utilities
  -----------------------------------------------------------------------

Shared modules should contain stable cross-service contracts and
utilities---not business logic that couples services together.

------------------------------------------------------------------------

# 21. Local setup and execution

## 21.1 Prerequisites

-   Java 21.
-   Maven compatible with the project wrapper/build.
-   Docker Engine or Docker Desktop.
-   Docker Compose v2.
-   Python 3 for the development JWT helper.
-   Git.

Check versions:

``` bash
java -version
mvn -version
docker --version
docker compose version
```

## 21.2 Clone repository

``` bash
git clone https://github.com/coder-stat920715/kafka-shield.git
cd kafka-shield
```

## 21.3 Configure environment

``` bash
cp .env.example .env
```

Fill every required blank value in `.env`. Do not commit `.env` or real
secrets.

## 21.4 Start Kafka cluster profile

The Compose file documents a three-broker KRaft cluster profile:

``` bash
docker compose --profile cluster up -d --wait
```

The cluster profile documents:

-   Kafka broker 1: host port `29092`.
-   Kafka broker 2: host port `39092`.
-   Kafka broker 3: host port `49092`.
-   Schema Registry: host port `8081`.
-   Kafka UI: host port `8085`.

These ports are host mappings; verify the actual Compose output before
use.

## 21.5 Start lightweight development broker

``` bash
docker compose --profile dev up -d
```

The dev profile uses a single Kafka broker and is not suitable for
broker-failure or replication demonstrations.

## 21.6 Verify infrastructure

``` bash
scripts/verify-infrastructure.sh
```

Inspect running containers:

``` bash
docker compose ps
```

Inspect logs:

``` bash
docker compose logs -f kafka-1
```

## 21.7 Build and test

``` bash
mvn -B -ntp clean verify
```

The repository documentation states that Docker is needed for
integration/migration tests that use Testcontainers. If a test fails,
diagnose the actual build/runtime issue; do not mark the build
successful based on source inspection alone.

## 21.8 Generate a development JWT

``` bash
python3 scripts/dev-token.py ADMIN
```

The documented helper creates local development key material and prints
a JWT. Keep generated keys under ignored local secrets and never use
development keys in production.

Set the public key path and service database passwords:

``` bash
export JWT_PUBLIC_KEY_PATH="$PWD/secrets/jwt-public.pem"

export PRODUCER_DB_PASSWORD='replace-me'
export CONSUMER_DB_PASSWORD='replace-me'
export RECOVERY_DB_PASSWORD='replace-me'
export TRACKING_DB_PASSWORD='replace-me'
export NOTIFICATION_DB_PASSWORD='replace-me'
```

Use secure secret injection in real deployments rather than shell
history or committed environment files.

## 21.9 Start service applications

After successful build, the repository README documents launching the
service JARs individually:

``` bash
for s in \
  payment-producer-service \
  payment-consumer-service \
  retry-recovery-service \
  message-tracking-service \
  notification-service
do
  java -jar "$s/target/$s-0.1.0-SNAPSHOT.jar" &
done
```

Verify the generated JAR names and each service's required environment
variables before running. This command is a local convenience, not a
production process supervisor.

## 21.10 Docker Compose caveat

The current repository documents infrastructure services in Compose, but
not a complete Compose application deployment for all five
microservices. A Dockerfile is documented for the producer only.
Build/run the application services separately unless the Compose
deployment has since been extended.

------------------------------------------------------------------------

# 22. Failure simulation and operational runbooks

Run failure drills only in a local/test environment with test data.

## 22.1 Consumer crash

**Goal:** demonstrate partition reassignment and duplicate-safe
processing.

1.  Submit a payment.
2.  Identify the consumer processing its partition.
3.  Stop that consumer while a record is in flight.
4.  Observe group rebalance.
5.  Confirm another consumer receives the uncommitted record.
6.  Inspect the inbox and ledger.
7.  Confirm the business effect exists once.

Expected result: possible redelivery, one business effect.

## 22.2 PostgreSQL outage

**Goal:** demonstrate no premature acknowledgement.

1.  Generate a controlled stream of payment events.
2.  Stop the consumer database.
3.  Observe consumer processing failures and lag.
4.  Confirm source records are not acknowledged as successful.
5.  Restart PostgreSQL.
6.  Observe processing recovery.
7.  Verify ledger uniqueness and inbox status.

Expected result: backlog grows while the database is unavailable;
processing resumes after recovery without duplicate business effects.

## 22.3 Duplicate event

**Goal:** demonstrate idempotent consumer behavior.

1.  Publish the same `eventId` twice.
2.  Inspect consumer logs.
3.  Inspect inbox row.
4.  Inspect ledger entries.

Expected result: one financial effect; subsequent delivery is treated as
duplicate.

## 22.4 Poison message

**Goal:** demonstrate permanent failure handling.

1.  Publish malformed or invalid event data.
2.  Observe deserialization/validation classification.
3.  Confirm DLT publication.
4.  Confirm original topic/partition/offset and exception metadata are
    preserved.
5.  Search the DLT record in recovery/tracking.

Expected result: bad event is isolated and discoverable.

## 22.5 Retry exhaustion

**Goal:** demonstrate retry progression.

1.  Configure a deterministic transient failure in a test profile.
2.  Publish a valid event.
3.  Observe retry tiers and retry metadata.
4.  Allow attempts to exhaust.
5.  Confirm DLT publication.
6.  Verify retry history.

Expected result: bounded retry attempts followed by DLT.

## 22.6 DLT publishing failure

**Goal:** prove that failed recovery routing cannot silently lose a
record.

1.  Make the DLT destination unavailable in a test environment.
2.  Cause a permanent or exhausted failure.
3.  Observe the routing exception.
4.  Verify source offset is not acknowledged as recovered.
5.  Restore DLT availability.
6.  Verify eventual routing.

Expected result: source record remains recoverable until confirmed
routing.

## 22.7 Kafka broker failure

**Goal:** understand broker availability and replication behavior.

1.  Start the three-broker cluster profile.
2.  Publish test events.
3.  Stop one broker.
4.  Inspect partition leader/ISR state.
5.  Observe producer acknowledgement behavior.
6.  Restart broker and verify replica recovery.

Expected result depends on partition leader placement and ISR state.
With RF=3 and min ISR=2, writes with `acks=all` can continue while at
least two in-sync replicas remain available.

## 22.8 Consumer overload

**Goal:** measure backlog and recovery capacity.

1.  Produce faster than consumers can process.
2.  Record producer and consumer rates.
3.  Observe lag by partition.
4.  Inspect CPU, database pool, latency and hot keys.
5.  Scale consumers only within partition limits.
6.  Optimize the actual bottleneck.
7.  Measure time to drain backlog after load returns to normal.

## 22.9 Ordering under retry

**Goal:** demonstrate retry-topic ordering trade-off.

1.  Publish E1 and E2 for the same account.
2.  Force E1 to fail transiently.
3.  Let E2 process on the main topic.
4.  Observe E1's delayed retry.
5.  Document whether E2 completed first.

Expected result: non-blocking retry can allow E2 to overtake E1. Use
blocking partition retries or per-account sequencing if strict order is
mandatory.

------------------------------------------------------------------------

# 23. Testing strategy

## Unit tests

-   Payment request validation.
-   API idempotency behavior.
-   Outbox row creation and state transition.
-   Exception classification.
-   Inbox duplicate claim.
-   Ledger uniqueness behavior.
-   Retry tier selection.
-   DLT metadata construction.
-   Replay authorization and audit.
-   Tracking projection update.
-   Alert deduplication and recovery state.

## Integration tests

Use real Kafka and PostgreSQL containers where configured:

-   Producer API to outbox persistence.
-   Outbox relay to Kafka.
-   Kafka consumer to database transaction.
-   Duplicate delivery and offset behavior.
-   Retry topic routing.
-   DLT routing.
-   DLT publishing failure.
-   Recovery service registration and replay.
-   Audit outbox to tracking projection.
-   Migration validation.

## End-to-end tests

Verify the complete flow:

``` text
POST payment
  -> producer DB transaction
  -> outbox relay
  -> Kafka main topic
  -> consumer
  -> inbox + ledger transaction
  -> offset acknowledgement
  -> audit outbox
  -> audit Kafka topic
  -> tracking projection
  -> tracking query API
```

## Test evidence policy

A test is complete only when it has actually run and passed in a
reproducible environment. Record:

-   Commit SHA.
-   Java/Maven/Docker versions.
-   Test command.
-   Test count and result.
-   Container image versions.
-   Test duration.
-   Known skipped tests and reasons.

------------------------------------------------------------------------

# 24. Known limitations and implementation status

This section is intentionally explicit. It prevents architecture
intentions from being mistaken for verified implementation.

The repository's existing verification note states that the code was
prepared without Maven, Docker or a Kafka cluster available. The checks
described there include shared-module Java compilation with `javac`,
syntax-level inspection of other Java sources, PostgreSQL migration
parsing, YAML/JSON/shell parsing and execution of the development JWT
helper.

**The following had not been verified in that repository snapshot:**

-   Full Maven build.
-   Unit test execution.
-   Integration test execution.
-   Docker Compose startup.
-   Kafka cluster startup.
-   End-to-end application execution.
-   Performance benchmarks.

### Documented open work

  -----------------------------------------------------------------------
  Area                                Current documented status
  ----------------------------------- -----------------------------------
  JSON event payloads                 Used by services

  Avro + Schema Registry              Infrastructure provisioned; service
                                      integration not wired

  Producer JWT                        Not implemented; producer trusts
                                      `X-Client-Id`

  Kafka SASL/SCRAM                    Not configured

  Kafka TLS                           Not configured

  OpenAPI/Swagger                     Not generated

  Large-payload claim-check flow      Not implemented

  Saga extension                      Not implemented

  Application services in Compose     Not fully configured;
                                      infrastructure Compose exists

  Dockerfiles                         Producer Dockerfile documented;
                                      full service image set not
                                      documented

  Performance tests                   No Gatling/k6 benchmark report

  ArchUnit tests                      Not implemented

  WireMock tests                      Not implemented

  Kafka broker/replication Grafana    Need a JMX or Kafka exporter not
  panels                              included in documented setup

  KRaft controllers                   Combined broker/controller mode
                                      used for local demo; dedicated
                                      production controllers recommended

  Tracking history deduplication      Duplicate history rows may occur
                                      after redelivery
  -----------------------------------------------------------------------

### What to do before calling the platform production-ready

1.  Run `mvn clean verify` and fix all compilation/test failures.
2.  Start the cluster and dev Compose profiles independently.
3.  Run the producer-to-consumer happy path.
4.  Execute all failure drills in Section 22.
5.  Verify every offset/DB transaction boundary under crash injection.
6.  Add security for producer and Kafka transport.
7.  Wire Avro/Schema Registry or remove unused schema-registry claims
    from the deployment scope.
8.  Add service Dockerfiles and Compose application definitions if
    container deployment is a goal.
9.  Add load tests and publish measured results.
10. Add architecture/security tests and operational dashboards.
11. Validate backup, restore, retention and disaster-recovery
    procedures.

------------------------------------------------------------------------

# 25. Architecture decisions and trade-offs

The repository contains Architecture Decision Records under
`architecture/ADR/`. The following summarizes the key decisions
documented in the project.

  -----------------------------------------------------------------------
  Decision                Benefit                 Trade-off
  ----------------------- ----------------------- -----------------------
  At-least-once +         Practical DB/Kafka      Duplicate delivery must
  idempotent business     reliability without     be expected
  processing              distributed transaction 
                          coupling                

  Transactional Outbox    No lost publish intent  Relay delay and
                          after payment commit    duplicate publication
                                                  possible

  Inbox + ledger          Prevents duplicate      Requires inbox
  uniqueness              business effect         retention and database
                                                  indexing

  Manual acknowledgement  Offset follows business Incorrect
                          completion              acknowledgement
                                                  handling can stall or
                                                  replay records

  Account ID partition    Preserves per-account   Hot accounts can create
  key                     main-topic ordering     partition skew

  Retry topics            Isolates slow/failing   Can break ordering
                          records                 

  Blocking retry          Preserves partition     Can stall an entire
  alternative             order                   partition

  Asynchronous audit      Tracking outage does    Tracking is eventually
                          not block payment       consistent
                          transaction             

  Separate service        Clear ownership and     Cross-service queries
  databases               independent evolution   require APIs/events
  -----------------------------------------------------------------------

------------------------------------------------------------------------

# 26. Interview explanation

## 26.1 Two-minute Senior Java Architect answer

"In a high-volume Kafka-based microservices architecture, I would not
depend only on producer and consumer logging. I would implement a
complete message reliability, tracking and recovery mechanism.

First, on the producer side, I use a Transactional Outbox so that the
payment and event publication intent are persisted in one PostgreSQL
transaction. An outbox relay publishes the event to Kafka using an
idempotent producer, `acks=all`, retries and suitable batching. Every
event has a unique event ID and correlation ID.

Second, I partition Kafka topics and use consumer groups to achieve
horizontal scalability and parallel processing. The partition key is
selected according to business ordering requirements. In this project,
the documented key is payer account ID, so events for the same account
are routed to the same partition.

Third, I disable automatic offset commits and acknowledge records only
after successful business processing. The consumer uses an Inbox Pattern
and unique ledger constraints to prevent duplicate business transactions
if Kafka redelivers a record.

Fourth, transient failures are routed through controlled retry tiers.
Permanent failures or exhausted retries are sent to a Dead Letter Topic.
The source record is acknowledged only after retry or DLT publication is
confirmed.

Fifth, I maintain message lifecycle tracking using asynchronous audit
events. An operator can search by event ID and inspect processing
history, retry attempts, exception details and replay status.

Finally, I integrate Prometheus, Grafana, structured logs and
distributed tracing to monitor consumer lag, throughput, processing
latency, failures and DLT volume. If lag increases, I investigate
partition distribution and downstream bottlenecks before scaling
consumers.

My objective is reliable at-least-once delivery, idempotent business
processing, controlled recovery and end-to-end traceability---not an
unrealistic claim of exactly-once behavior across Kafka and an external
database."

## 26.2 Follow-up questions to prepare

  -----------------------------------------------------------------------
  Interview question                  Key point
  ----------------------------------- -----------------------------------
  What if DB commits but offset       Redelivery; Inbox Pattern prevents
  commit fails?                       duplicate effect

  What if Kafka is down after payment Outbox retains pending event
  acceptance?                         

  Does producer idempotence prevent   No; API idempotency key is separate
  duplicate API calls?                

  Why use manual acknowledgement?     Do not advance committed progress
                                      before safe processing

  What is consumer lag?               Difference between log end and
                                      committed progress

  Can multiple consumers read one     Not concurrently assigned to
  partition in one group?             multiple group members

  Does retry topic preserve order?    No, later events may overtake

  What if DLT publish fails?          Do not acknowledge source as
                                      recovered

  Why asynchronous tracking?          Avoid tracking DB becoming a
                                      payment-processing dependency

  Is this exactly once?               At-least-once delivery with
                                      idempotent business effect
  -----------------------------------------------------------------------

------------------------------------------------------------------------

# 27. Future enhancements

Prioritize future work by business value and operational risk:

1.  Complete Maven, integration and end-to-end verification.
2.  Add JWT authentication to the producer.
3.  Add Kafka TLS, SASL/SCRAM and ACLs.
4.  Wire Avro serialization and Schema Registry compatibility checks.
5.  Add complete Dockerfiles and Compose application deployment for
    every service.
6.  Add OpenAPI documentation.
7.  Add a JMX/Kafka exporter for broker and replication dashboards.
8.  Add Gatling/k6 performance scenarios and measured benchmark reports.
9.  Add tracking projection deduplication.
10. Add large-payload claim-check using MinIO/S3 object references.
11. Add per-account ordering/parking strategy for strict-order
    workflows.
12. Add ArchUnit and security architecture tests.
13. Add WireMock tests for downstream dependency failures.
14. Add disaster recovery, backup/restore and retention automation.
15. Evaluate Saga only when a genuine multi-service business transaction
    requires it.

------------------------------------------------------------------------

## Final design summary

KafkaShield demonstrates a practical enterprise approach to Kafka
reliability:

-   **Producer:** API idempotency + Transactional Outbox + idempotent
    Kafka producer.
-   **Messaging:** partitioned topics + replication + consumer groups.
-   **Consumer:** manual acknowledgement + Inbox Pattern + transactional
    business update.
-   **Failure handling:** exception classification + retry tiers +
    confirmed DLT routing.
-   **Recovery:** DLT registration + authorized replay + replay audit.
-   **Tracking:** asynchronous audit outbox + tracking projection and
    history.
-   **Operations:** consumer lag + Micrometer/Prometheus + Grafana +
    tracing + alert deduplication.
-   **Security:** JWT roles where implemented, with explicit hardening
    gaps documented.

**The core guarantee is simple:** records may be delivered more than
once, but the business operation must not be applied more than once.
Every failure must remain observable, recoverable and auditable.

------------------------------------------------------------------------

*Documentation should evolve with the code. Update the diagrams, API
list, configuration details, test evidence and implementation-status
table whenever the implementation changes.*
