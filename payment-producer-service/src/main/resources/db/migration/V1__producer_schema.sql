-- producer_db: payments, transactional outbox, API idempotency, bulk jobs.

CREATE TABLE payment (
    payment_id        UUID           PRIMARY KEY,
    payer_account_id  VARCHAR(64)    NOT NULL,
    payee_account_id  VARCHAR(64)    NOT NULL,
    amount            NUMERIC(19, 4) NOT NULL CHECK (amount > 0),
    currency          CHAR(3)        NOT NULL,
    status            VARCHAR(20)    NOT NULL DEFAULT 'ACCEPTED'
                      CHECK (status IN ('ACCEPTED', 'PUBLISHED', 'PUBLISH_FAILED')),
    correlation_id    VARCHAR(64)    NOT NULL,
    created_at        TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ    NOT NULL DEFAULT now(),
    version           BIGINT         NOT NULL DEFAULT 0,
    CONSTRAINT payment_distinct_accounts CHECK (payer_account_id <> payee_account_id)
);
CREATE INDEX idx_payment_payer ON payment (payer_account_id, created_at DESC);
CREATE INDEX idx_payment_correlation ON payment (correlation_id);

-- event_id is the Kafka event identity. sequence preserves per-aggregate publish order.
CREATE TABLE outbox_event (
    event_id       UUID         PRIMARY KEY,
    sequence       BIGINT       GENERATED ALWAYS AS IDENTITY,
    aggregate_id   UUID         NOT NULL,
    topic          VARCHAR(255) NOT NULL,
    partition_key  VARCHAR(128) NOT NULL,
    payload        BYTEA        NOT NULL,
    headers        JSONB        NOT NULL DEFAULT '{}'::jsonb,
    status         VARCHAR(12)  NOT NULL DEFAULT 'PENDING'
                   CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    attempts       INTEGER      NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error     TEXT,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ
);
CREATE UNIQUE INDEX uq_outbox_sequence ON outbox_event (sequence);
-- The relay only scans unpublished rows, so keep that index tiny.
CREATE INDEX idx_outbox_pending ON outbox_event (sequence) WHERE status = 'PENDING';
CREATE INDEX idx_outbox_aggregate ON outbox_event (aggregate_id);
CREATE INDEX idx_outbox_published_at ON outbox_event (published_at) WHERE status = 'PUBLISHED';

CREATE TABLE api_idempotency (
    client_id        VARCHAR(64)  NOT NULL,
    idempotency_key  VARCHAR(128) NOT NULL,
    request_hash     CHAR(64)     NOT NULL,
    payment_id       UUID,
    response_status  INTEGER,
    response_body    JSONB,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    expires_at       TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (client_id, idempotency_key)
);
CREATE INDEX idx_api_idempotency_expires ON api_idempotency (expires_at);

CREATE TABLE bulk_job (
    job_id           UUID        PRIMARY KEY,
    requested_count  INTEGER     NOT NULL CHECK (requested_count > 0),
    generated_count  INTEGER     NOT NULL DEFAULT 0 CHECK (generated_count >= 0),
    status           VARCHAR(12) NOT NULL DEFAULT 'RUNNING'
                     CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED')),
    error            TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
