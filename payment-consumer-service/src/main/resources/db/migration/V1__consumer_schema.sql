-- consumer_db: accounts, ledger, inbox (idempotency), audit outbox.

CREATE TABLE account (
    account_id  VARCHAR(64)    PRIMARY KEY,
    currency    CHAR(3)        NOT NULL,
    balance     NUMERIC(19, 4) NOT NULL,
    version     BIGINT         NOT NULL DEFAULT 0,   -- optimistic locking
    updated_at  TIMESTAMPTZ    NOT NULL DEFAULT now()
);

-- The inbox row is the idempotency arbiter: PRIMARY KEY (event_id) rejects a second insert.
CREATE TABLE inbox_event (
    event_id               UUID         PRIMARY KEY,
    payment_id             UUID         NOT NULL,
    topic                  VARCHAR(255) NOT NULL,
    partition_id           INTEGER      NOT NULL,
    kafka_offset           BIGINT       NOT NULL,
    consumer_group         VARCHAR(255) NOT NULL,
    status                 VARCHAR(20)  NOT NULL
                           CHECK (status IN ('RECEIVED', 'PROCESSING', 'SUCCESS', 'FAILED',
                                             'RETRY_PENDING', 'DLT', 'REPLAYED')),
    attempt_count          INTEGER      NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    received_at            TIMESTAMPTZ  NOT NULL DEFAULT now(),
    processing_started_at  TIMESTAMPTZ,
    processed_at           TIMESTAMPTZ,
    last_error             TEXT
);
CREATE INDEX idx_inbox_status ON inbox_event (status, received_at);
CREATE INDEX idx_inbox_payment ON inbox_event (payment_id);

CREATE TABLE payment_ledger (
    ledger_id    UUID           PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id     UUID           NOT NULL REFERENCES inbox_event (event_id),
    payment_id   UUID           NOT NULL,
    account_id   VARCHAR(64)    NOT NULL REFERENCES account (account_id),
    entry_type   VARCHAR(6)     NOT NULL CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    amount       NUMERIC(19, 4) NOT NULL CHECK (amount > 0),
    currency     CHAR(3)        NOT NULL,
    created_at   TIMESTAMPTZ    NOT NULL DEFAULT now(),
    -- A second application of the same event can never add another entry of the same type.
    CONSTRAINT uq_ledger_event_entry UNIQUE (event_id, entry_type)
);
CREATE INDEX idx_ledger_account ON payment_ledger (account_id, created_at DESC);
CREATE INDEX idx_ledger_payment ON payment_ledger (payment_id);

-- Operational audit events written in the business transaction, published to Kafka after commit (ADR-005).
CREATE TABLE audit_outbox (
    id            BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id      UUID        NOT NULL,
    event_type    VARCHAR(40) NOT NULL,
    payload       JSONB       NOT NULL,
    status        VARCHAR(12) NOT NULL DEFAULT 'PENDING'
                  CHECK (status IN ('PENDING', 'PUBLISHED')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
CREATE INDEX idx_audit_outbox_pending ON audit_outbox (id) WHERE status = 'PENDING';
