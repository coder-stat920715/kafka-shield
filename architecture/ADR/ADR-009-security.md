# ADR-009: JWT resource servers with local dev issuer

- Status: Accepted (pending reviewer sign-off)
- Date: 2026-11-28

## Context
Replay and admin APIs must be authorized and auditable.

## Decision
Each service is a Spring Security OAuth2 resource server validating RS256 JWTs. A local dev issuer signs tokens with keys supplied through environment or mounted files. Roles: ADMIN, OPERATOR, VIEWER. Bulk replay is ADMIN only. Kafka SASL/SCRAM and TLS are provided in a secure Compose profile. No secrets in the repository.

## Consequences
Realistic authorization model. Dev issuer is not production identity; Keycloak or a corporate IdP replaces it without service changes.
