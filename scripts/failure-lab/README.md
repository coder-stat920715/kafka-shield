# Failure Simulation Lab

Status of each scenario. "Automated" means a test or script exists; none of them has been executed by the author of
this repository yet (no Docker was available during implementation). Run them and keep the output; do not quote
results that you did not produce.

| # | Scenario | Coverage | How to run | What proves it |
|---|---|---|---|---|
| 1 | Consumer crash | Manual procedure | Run two consumer instances (`SERVER_PORT=8092` for the second), send load, `kill -9` one, watch `GET /api/v1/consumer/status` and the rebalance logs | Ledger delta equals 2 x events, no duplicate `payment_ledger` rows per `(event_id, entry_type)` (DB constraint) |
| 2 | Database outage | `02-database-outage.sh` | script | Lag grows, retry/DLT counters stay 0, lag drains after restart, ledger delta exact |
| 3 | Duplicate message | `ConsumerFlowIT.duplicateDeliveryDoesNotDebitTwice`, `PaymentFlowIT.sameIdempotencyKey...` | `mvn verify` | One ledger pair, one outbox row |
| 4 | Poison message | `ConsumerFlowIT.poisonMessageGoesToDlt...` | `mvn verify` | DLT record with `x-failure-type=PERMANENT` and exception headers |
| 5 | Retry exhaustion | `ConsumerFlowIT.repeatedTransientFailures...` (200/300/400 ms tiers) | `mvn verify` | 3 `RETRY_PENDING` + 1 `DLT` audit rows |
| 6 | DLT publish failure | `FailureHandlerTest.unconfirmedPublish...` and `06-dlt-unavailable.sh` | script needs the 3-broker cluster | Record stays unacknowledged, 0 DLT records while unavailable, exactly 1 after recovery |
| 7 | Broker failure | `scripts/verify-infrastructure.sh` (write path with 1 and 2 brokers down) | script | Writes succeed with ISR 2, rejected below min ISR |
| 8 | Consumer overload | `08-consumer-overload.sh` | script, second instance started manually | Lag curve and drain time (record the output yourself) |
| 9 | Ordering failure | Manual procedure, see below | manual | Observed order vs expected |
| 10 | Large payload | **Not implemented.** MinIO is provisioned but the claim-check flow is not built | n/a | n/a |
| 11 | Replay duplicate | `ReplayServiceTest` (replay mechanics) + consumer inbox (`duplicateDelivery...`) | `mvn verify`; end-to-end is manual | Replay of a processed event leaves the ledger unchanged |
| 12 | Producer crash after commit | `PaymentFlowIT.pendingRowLeftByACrashedProducer...` | `mvn verify` | PENDING outbox row is published by the relay |

## Scenario 9 procedure (ordering)
1. Make one account fail transiently once: temporarily inject a transient failure for event 1 of 3 payments from the
   same payer (for example by stopping PostgreSQL for 2 seconds right after event 1 is consumed is not reliable;
   prefer a test double as in `ConsumerFlowIT`, using `@MockitoSpyBean LedgerRepository`).
2. Publish events E1, E2, E3 for the same payer in that order.
3. Observe the order of `payment_ledger.created_at`. With non-blocking retry topics E1 is applied AFTER E2 and E3.
   This is the documented behaviour (ADR-003). For strict per-account ordering use blocking retries on the main
   topic (stalls the partition) or per-account parking.
