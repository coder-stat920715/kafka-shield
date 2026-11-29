# ADR-002: Partition key is accountId

- Status: Accepted (pending reviewer sign-off)
- Date: 2026-11-28

## Context
Kafka orders records only within a partition. Payments on one account must be applied in order; payments on different accounts are independent.

## Decision
Key payment-events by accountId by default. paymentId is a configuration option for workloads with no ordering need. Retry topics keep the same key and the same partition count as the main topic.

## Consequences
Per-account ordering on the happy path. Hot accounts create hot partitions. Useful consumer concurrency is capped by partition count (12). Key salting is not allowed where ordering is required.
