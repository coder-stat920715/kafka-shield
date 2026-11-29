# Low-Level Design

## Consumer transaction (PaymentProcessingService.process)
1. `InboxRepository.claim` - one statement: insert, or re-claim unless status is SUCCESS/REPLAYED. 0 rows = duplicate.
2. `LedgerRepository.apply` - insert missing accounts, `SELECT ... FOR UPDATE` both accounts in sorted order
   (no deadlocks between opposite payments), balance check, two updates, two ledger rows.
3. `markSuccess` (SUCCESS, or REPLAYED when `x-replay-count` > 0), then `audit_outbox` insert. Commit.
4. The listener acknowledges only after step 3 returns.

## Failure routing (FailureHandler)
`PERMANENT` or attempts exhausted -> DLT. Otherwise retry tier `retryTopics[attempt]` with headers
`x-retry-attempt`, `x-retry-not-before`. Publish is synchronous and confirmed; failure throws
`RoutingFailedException` and the listener `nack`s. `FailureRecorder` writes inbox status and an audit row in a separate
best-effort transaction after the publish is confirmed.

## Outbox relay (producer)
`SELECT ... WHERE status='PENDING' ORDER BY sequence LIMIT n FOR UPDATE SKIP LOCKED`, async send of the batch, wait per
future, mark successes PUBLISHED, count attempts and keep `last_error` for failures (rows stay PENDING).
Ordering relies on the idempotent producer (max.in.flight <= 5). A failed record is retried on the next poll; later
records for the same key may already have been sent, so strict per-key ordering across relay failures is not guaranteed.

## Replay (ReplayService)
Claim DLT record (optimistic `status` transition to REPLAY_PENDING) -> insert replay_request/audit -> confirmed publish
to `payment-events` with the original key and eventId plus `x-replay-count`, `x-replay-id` -> mark REPLAYED.
Publish failure restores DLT. Stale REPLAY_PENDING (default 5 min) can be replayed again. Limit per event is configurable.

## Data model
Schemas are in each service's `src/main/resources/db/migration/V1__*.sql`.
