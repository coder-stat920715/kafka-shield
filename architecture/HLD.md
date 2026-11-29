# High-Level Design
See README sections 1-5 for the context/container diagrams and reliability decisions. Topic topology:

| Topic | Partitions | RF | min ISR | Retention | Producer | Consumer |
|---|---|---|---|---|---|---|
| payment-events | 12 | 3 | 2 | 7d | producer relay, recovery replay | payment-consumer |
| payment-events-retry-1s / 5s / 30s | 12 | 3 | 2 | 1d | payment-consumer | payment-consumer (retry listener) |
| payment-events-dlt | 6 | 3 | 2 | 30d | payment-consumer | retry-recovery |
| payment-audit-events | 12 | 3 | 2 | 3d | consumer audit relay, recovery | message-tracking |
| payment-notification-events | 3 | 3 | 2 | 3d | reserved | reserved |

`payment-notification-events` is created but not used by the current notification service.
