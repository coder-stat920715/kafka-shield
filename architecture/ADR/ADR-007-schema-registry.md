# ADR-007: Avro with Confluent Schema Registry

- Status: Accepted (pending reviewer sign-off)
- Date: 2026-11-28

## Context
The platform needs schema validation and compatibility checks for event evolution.

## Decision
Use Avro with Confluent Schema Registry, compatibility mode BACKWARD, schemas in common-events. Apicurio Registry is the documented alternative if licensing review rejects Confluent Community License. Exact serializer and registry versions are pinned in Phase 2 after checking Maven Central and Confluent documentation.

## Consequences
Compile-time schema contracts and registry-enforced evolution. Adds one infrastructure component and Confluent repository access.
