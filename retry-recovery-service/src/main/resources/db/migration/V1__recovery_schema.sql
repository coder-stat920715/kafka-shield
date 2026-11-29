-- recovery_db: DLT registry, replay requests, replay audit, administrative audit log.

CREATE TABLE dlt_record (
    dlt_record_id       UUID         PRIMARY KEY,
    event_id            UUID         NOT NULL,
    payment_id          UUID,
    status              VARCHAR(16)  NOT NULL DEFAULT 'DLT'
                        CHECK (status IN ('DLT', 'REPLAY_PENDING', 'REPLAYED', 'DISCARDED')),
    original_topic      VARCHAR(255) NOT NULL,
    original_partition  INTEGER      NOT NULL,
    original_offset     BIGINT       NOT NULL,
    dlt_topic           VARCHAR(255) NOT NULL,
    dlt_partition       INTEGER      NOT NULL,
    dlt_offset          BIGINT       NOT NULL,
    failure_type        VARCHAR(12)  NOT NULL CHECK (failure_type IN ('TRANSIENT', 'PERMANENT')),
    exception_type      VARCHAR(255),
    error_message       TEXT,
    payload             BYTEA,
    headers             JSONB        NOT NULL DEFAULT '{}'::jsonb,
    replay_count        INTEGER      NOT NULL DEFAULT 0 CHECK (replay_count >= 0),
    first_seen_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_updated_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    version             BIGINT       NOT NULL DEFAULT 0,
    -- The same DLT record can be consumed twice (redelivery); the coordinates make it idempotent.
    CONSTRAINT uq_dlt_coordinates UNIQUE (dlt_topic, dlt_partition, dlt_offset)
);
CREATE INDEX idx_dlt_record_event ON dlt_record (event_id);
CREATE INDEX idx_dlt_record_status_seen ON dlt_record (status, first_seen_at);

CREATE TABLE replay_request (
    replay_id       UUID         PRIMARY KEY,
    dlt_record_id   UUID         NOT NULL REFERENCES dlt_record (dlt_record_id),
    event_id        UUID         NOT NULL,
    replay_attempt  INTEGER      NOT NULL CHECK (replay_attempt > 0),
    requested_by    VARCHAR(128) NOT NULL,
    requested_role  VARCHAR(16)  NOT NULL CHECK (requested_role IN ('ADMIN', 'OPERATOR')),
    reason          TEXT,
    status          VARCHAR(12)  NOT NULL DEFAULT 'REQUESTED'
                    CHECK (status IN ('REQUESTED', 'PUBLISHED', 'FAILED')),
    error           TEXT,
    requested_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ
);
CREATE INDEX idx_replay_request_event ON replay_request (event_id, requested_at DESC);
CREATE INDEX idx_replay_request_status ON replay_request (status, requested_at);

CREATE TABLE replay_audit (
    id           BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    replay_id    UUID         NOT NULL REFERENCES replay_request (replay_id),
    actor        VARCHAR(128) NOT NULL,
    action       VARCHAR(40)  NOT NULL,
    outcome      VARCHAR(20)  NOT NULL,
    detail       JSONB,
    occurred_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX idx_replay_audit_replay ON replay_audit (replay_id, occurred_at);

CREATE TABLE admin_audit_log (
    id           BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    actor        VARCHAR(128) NOT NULL,
    role         VARCHAR(16)  NOT NULL,
    action       VARCHAR(80)  NOT NULL,
    target       VARCHAR(255),
    result       VARCHAR(20)  NOT NULL,
    source_ip    VARCHAR(64),
    occurred_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX idx_admin_audit_actor ON admin_audit_log (actor, occurred_at DESC);
CREATE INDEX idx_admin_audit_occurred ON admin_audit_log (occurred_at DESC);
