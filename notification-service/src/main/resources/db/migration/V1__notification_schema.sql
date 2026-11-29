-- notification_db: configurable alert rules, per-rule incident state (deduplication), history.

CREATE TABLE alert_rule (
    rule_id         VARCHAR(64)    PRIMARY KEY,
    description     VARCHAR(255)   NOT NULL,
    metric          VARCHAR(80)    NOT NULL,
    comparison      VARCHAR(2)     NOT NULL CHECK (comparison IN ('GT', 'LT')),
    threshold       NUMERIC(19, 4) NOT NULL,
    window_seconds  INTEGER        NOT NULL CHECK (window_seconds > 0),
    severity        VARCHAR(10)    NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    enabled         BOOLEAN        NOT NULL DEFAULT TRUE,
    updated_at      TIMESTAMPTZ    NOT NULL DEFAULT now()
);

-- One row per rule. state FIRING plus last_notified_at implements "alert once per incident".
CREATE TABLE alert_state (
    rule_id            VARCHAR(64)    PRIMARY KEY REFERENCES alert_rule (rule_id),
    state              VARCHAR(8)     NOT NULL DEFAULT 'OK' CHECK (state IN ('OK', 'FIRING')),
    first_fired_at     TIMESTAMPTZ,
    last_notified_at   TIMESTAMPTZ,
    last_value         NUMERIC(19, 4),
    resolved_at        TIMESTAMPTZ,
    notification_count INTEGER        NOT NULL DEFAULT 0 CHECK (notification_count >= 0),
    updated_at         TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE TABLE alert_history (
    id           BIGINT         GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rule_id      VARCHAR(64)    NOT NULL REFERENCES alert_rule (rule_id),
    transition   VARCHAR(12)    NOT NULL CHECK (transition IN ('FIRED', 'REPEATED', 'RECOVERED')),
    value        NUMERIC(19, 4),
    channels     VARCHAR(255),
    occurred_at  TIMESTAMPTZ    NOT NULL DEFAULT now()
);
CREATE INDEX idx_alert_history_rule ON alert_history (rule_id, occurred_at DESC);
CREATE INDEX idx_alert_history_occurred ON alert_history (occurred_at DESC);

-- Initial defaults only. They are starting points to be tuned after benchmarking (Phase 16), not measured values.
INSERT INTO alert_rule (rule_id, description, metric, comparison, threshold, window_seconds, severity) VALUES
 ('CONSUMER_LAG_HIGH',          'Consumer lag above threshold',            'consumer_lag_records',                'GT', 10000, 300, 'WARNING'),
 ('FAILED_MESSAGES_SPIKE',      'Sudden increase in failed messages',      'failed_messages_per_minute',          'GT', 100,   300, 'WARNING'),
 ('DLT_COUNT_HIGH',             'DLT message count above threshold',       'dlt_message_count',                   'GT', 50,    300, 'CRITICAL'),
 ('PRODUCER_PUBLISH_FAILURE',   'Producer publishing failures',            'producer_publish_failures_per_minute','GT', 0,     120, 'CRITICAL'),
 ('CONSUMER_INSTANCE_DOWN',     'Consumer instance unavailable',           'consumer_instances_up',               'LT', 1,     60,  'CRITICAL'),
 ('KAFKA_BROKER_DOWN',          'Kafka broker unavailable',                'kafka_brokers_up',                    'LT', 3,     60,  'CRITICAL'),
 ('DATABASE_CONNECTIVITY',      'Database connectivity failure',           'database_up',                         'LT', 1,     60,  'CRITICAL'),
 ('HIGH_PROCESSING_LATENCY',    'High processing latency (p99, ms)',       'processing_latency_p99_ms',           'GT', 5000,  300, 'WARNING'),
 ('RETRY_BACKLOG_GROWING',      'Retry backlog increasing',                'retry_backlog_records',               'GT', 1000,  300, 'WARNING'),
 ('UNDER_REPLICATED_PARTITIONS','Under-replicated Kafka partitions',       'under_replicated_partitions',         'GT', 0,     120, 'CRITICAL');
INSERT INTO alert_state (rule_id) SELECT rule_id FROM alert_rule;
