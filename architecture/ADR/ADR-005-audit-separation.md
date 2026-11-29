# ADR-005: Business correctness is separate from operational audit

- Status: Accepted (pending reviewer sign-off)
- Date: 2026-11-28

## Context
Writing several audit rows per event inside the consumer transaction would make the tracking tables a throughput bottleneck.

## Decision
The consumer transaction writes only the payment effect, the inbox row and an audit_outbox row. The audit relay publishes to payment-audit-events after commit. message-tracking-service consumes that topic and persists history asynchronously in batches.

## Consequences
Tracking is eventually consistent (small lag). Business correctness never depends on tracking availability. Success-event sampling can be added if needed.
