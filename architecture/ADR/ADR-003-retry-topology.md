# ADR-003: Non-blocking retry topics with a strict-ordering mode

- Status: Accepted (pending reviewer sign-off)
- Date: 2026-11-28

## Context
Blocking retries stall a whole partition. Non-blocking retry topics keep throughput but let later events of the same account overtake a failed one.

## Decision
Default: non-blocking topics payment-events-retry-1s, -5s, -30s, then payment-events-dlt. Strict-ordering mode: blocking in-place retries with backoff on the main topic, partition stalls, then DLT. Optional later extension: per-account parking so later events of a parked account are routed to retry as well. Ordering behaviour is demonstrated by failure scenario 9.

## Consequences
Default mode gives no ordering guarantee after a failure. Strict mode gives ordering at the cost of head-of-line blocking. Choice is per deployment configuration.
