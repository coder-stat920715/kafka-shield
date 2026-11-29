# ADR-004: Retry listeners live in the consumer service; recovery service owns DLT and replay

- Status: Accepted (pending reviewer sign-off)
- Date: 2026-11-28

## Context
Retry-topic records must run the same business logic as the main topic. A separate service would duplicate that logic or call back into the consumer.

## Decision
payment-consumer-service consumes the main and retry topics and publishes retry, DLT and audit records. retry-recovery-service consumes payment-events-dlt, keeps the DLT registry, runs replay with policy checks, and writes replay audit.

## Consequences
No duplicated business logic. Recovery service stays small and independently deployable. Replays re-enter through payment-events and the consumer inbox.
