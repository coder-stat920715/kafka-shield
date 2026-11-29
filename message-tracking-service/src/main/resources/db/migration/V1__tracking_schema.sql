-- tracking_db: read model plus history. High-volume history tables are range-partitioned by month.

CREATE TABLE message_tracking (
    event_id                   UUID         PRIMARY KEY,
    payment_id                 UUID,
    correlation_id             VARCHAR(64),
    trace_id                   VARCHAR(64),
    topic                      VARCHAR(255),
    partition_id               INTEGER,
    kafka_offset               BIGINT,
    consumer_group             VARCHAR(255),
    producer_timestamp         TIMESTAMPTZ,
    consumer_timestamp         TIMESTAMPTZ,
    processing_start_timestamp TIMESTAMPTZ,
    processing_end_timestamp   TIMESTAMPTZ,
    processing_status          VARCHAR(20)  NOT NULL
                               CHECK (processing_status IN ('RECEIVED', 'PROCESSING', 'SUCCESS', 'FAILED',
                                                            'RETRY_PENDING', 'DLT', 'REPLAYED')),
    retry_count                INTEGER      NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    exception_type             VARCHAR(255),
    error_message              TEXT,
    last_updated_timestamp     TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX idx_tracking_payment ON message_tracking (payment_id);
CREATE INDEX idx_tracking_correlation ON message_tracking (correlation_id);
CREATE INDEX idx_tracking_status_updated ON message_tracking (processing_status, last_updated_timestamp DESC);
CREATE INDEX idx_tracking_topic_partition ON message_tracking (topic, partition_id, kafka_offset);
CREATE INDEX idx_tracking_updated ON message_tracking (last_updated_timestamp DESC);

CREATE TABLE message_processing_history (
    id              BIGINT GENERATED ALWAYS AS IDENTITY,
    event_id        UUID         NOT NULL,
    status          VARCHAR(20)  NOT NULL,
    topic           VARCHAR(255),
    partition_id    INTEGER,
    kafka_offset    BIGINT,
    consumer_group  VARCHAR(255),
    exception_type  VARCHAR(255),
    error_message   TEXT,
    details         JSONB,
    occurred_at     TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (id, occurred_at)
) PARTITION BY RANGE (occurred_at);
CREATE INDEX idx_processing_history_event ON message_processing_history (event_id, occurred_at);

CREATE TABLE message_retry_history (
    id              BIGINT GENERATED ALWAYS AS IDENTITY,
    event_id        UUID         NOT NULL,
    retry_attempt   INTEGER      NOT NULL CHECK (retry_attempt > 0),
    retry_topic     VARCHAR(255) NOT NULL,
    scheduled_at    TIMESTAMPTZ,
    outcome         VARCHAR(20),
    exception_type  VARCHAR(255),
    error_message   TEXT,
    occurred_at     TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (id, occurred_at)
) PARTITION BY RANGE (occurred_at);
CREATE INDEX idx_retry_history_event ON message_retry_history (event_id, occurred_at);

CREATE TABLE message_dlt_history (
    id                  BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id            UUID         NOT NULL,
    dlt_topic           VARCHAR(255) NOT NULL,
    dlt_partition       INTEGER,
    dlt_offset          BIGINT,
    original_topic      VARCHAR(255),
    original_partition  INTEGER,
    original_offset     BIGINT,
    failure_type        VARCHAR(12)  CHECK (failure_type IN ('TRANSIENT', 'PERMANENT')),
    exception_type      VARCHAR(255),
    error_message       TEXT,
    occurred_at         TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX idx_dlt_history_event ON message_dlt_history (event_id);
CREATE INDEX idx_dlt_history_occurred ON message_dlt_history (occurred_at DESC);

CREATE TABLE message_replay_history (
    id              BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id        UUID         NOT NULL,
    replay_id       UUID         NOT NULL,
    replay_attempt  INTEGER      NOT NULL CHECK (replay_attempt > 0),
    requested_by    VARCHAR(128) NOT NULL,
    outcome         VARCHAR(20),
    reason          TEXT,
    occurred_at     TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX idx_replay_history_event ON message_replay_history (event_id, occurred_at DESC);

-- Retention helpers. The application schedules these (see LLD); partitions are dropped, never row-deleted.
CREATE FUNCTION ensure_month_partition(parent_table TEXT, month_start DATE)
RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF %I FOR VALUES FROM (%L) TO (%L)',
        parent_table || '_' || to_char(month_start, 'YYYYMM'),
        parent_table,
        month_start,
        (month_start + INTERVAL '1 month')::date);
END
$$;

CREATE FUNCTION drop_old_partitions(parent_table TEXT, keep_months INTEGER)
RETURNS INTEGER LANGUAGE plpgsql AS $$
DECLARE
    part RECORD;
    cutoff TEXT := to_char(date_trunc('month', current_date) - make_interval(months => keep_months), 'YYYYMM');
    dropped INTEGER := 0;
BEGIN
    FOR part IN
        SELECT c.relname AS name
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_class p ON p.oid = i.inhparent
        WHERE p.relname = parent_table
    LOOP
        IF right(part.name, 6) ~ '^[0-9]{6}$' AND right(part.name, 6) < cutoff THEN
            EXECUTE format('DROP TABLE %I', part.name);
            dropped := dropped + 1;
        END IF;
    END LOOP;
    RETURN dropped;
END
$$;

-- A DEFAULT partition prevents insert failures if the scheduler is late.
CREATE TABLE message_processing_history_default PARTITION OF message_processing_history DEFAULT;
CREATE TABLE message_retry_history_default PARTITION OF message_retry_history DEFAULT;

-- Current month plus the next two.
SELECT ensure_month_partition('message_processing_history', (date_trunc('month', current_date) + make_interval(months => m))::date)
FROM generate_series(0, 2) AS m;
SELECT ensure_month_partition('message_retry_history', (date_trunc('month', current_date) + make_interval(months => m))::date)
FROM generate_series(0, 2) AS m;
