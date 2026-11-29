# ADR-006: One PostgreSQL instance, one database per service

- Status: Accepted (pending reviewer sign-off)
- Date: 2026-11-28

## Context
Services must be independently deployable without shared schemas.

## Decision
Single PostgreSQL instance in Compose with separate databases (producer_db, consumer_db, tracking_db, recovery_db, notification_db) and a Flyway history per service. No cross-service SQL.

## Consequences
Simple local operation. Services can move to separate instances without code change. Failure simulation of a DB outage affects all services on that instance, which is documented.
