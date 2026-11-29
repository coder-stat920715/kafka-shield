# ADR-008: No Redis and no API gateway in v1

- Status: Accepted (pending reviewer sign-off)
- Date: 2026-11-28

## Context
The brief says not to add technology only to increase the component count.

## Decision
Alert deduplication state lives in PostgreSQL. Rate limiting uses Resilience4j in process. No Spring Cloud Gateway; path routing is a deployment concern. Redis can be added later for distributed rate limiting across many producer replicas.

## Consequences
Fewer moving parts. Rate limiting is per instance only until Redis is introduced.
