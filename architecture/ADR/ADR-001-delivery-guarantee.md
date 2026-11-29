# ADR-001: At-least-once delivery with idempotent processing

- Status: Accepted (pending reviewer sign-off)
- Date: 2026-11-28

## Context
Kafka offers exactly-once only within Kafka (idempotent producer, transactions). A PostgreSQL write and a Kafka offset commit cannot be made one atomic unit.

## Decision
Use at-least-once delivery. Make consumers idempotent with an inbox table (unique event_id) written in the same PostgreSQL transaction as the business effect. Acknowledge the offset only after that transaction commits. Kafka transactions are used only for Kafka-to-Kafka atomicity (for example retry or audit publishing). Documentation never claims end-to-end exactly-once across Kafka and PostgreSQL.

## Consequences
Duplicates are expected and harmless. A crash between DB commit and offset commit causes redelivery, which the inbox absorbs. Cost: one extra insert and unique index per event.
