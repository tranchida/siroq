CREATE TABLE IF NOT EXISTS audit_exchanges (
    id TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    parent_exchange_id TEXT NOT NULL DEFAULT '',
    mediation_name TEXT NOT NULL,
    mediation_version TEXT NOT NULL DEFAULT '',
    route_id TEXT NOT NULL,
    engine_id TEXT NOT NULL DEFAULT '',
    source_app TEXT NOT NULL DEFAULT '',
    message_type TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    duration_ms BIGINT NOT NULL DEFAULT 0,
    from_uri TEXT NOT NULL DEFAULT '',
    error_type TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    headers_in_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    headers_out_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    body_in_inline BYTEA,
    body_in_ref TEXT NOT NULL DEFAULT '',
    body_in_size BIGINT NOT NULL DEFAULT 0,
    body_out_inline BYTEA,
    body_out_ref TEXT NOT NULL DEFAULT '',
    body_out_size BIGINT NOT NULL DEFAULT 0,
    replayed_by TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE INDEX IF NOT EXISTS idx_audit_exchanges_headers_in_gin
    ON audit_exchanges USING GIN (headers_in_json);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_id
    ON audit_exchanges(id);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_correlation_id
    ON audit_exchanges(correlation_id);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_parent_exchange_id
    ON audit_exchanges(parent_exchange_id);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_mediation_started
    ON audit_exchanges(mediation_name, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_status_started
    ON audit_exchanges(status, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_started_at
    ON audit_exchanges(started_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS audit_steps (
    id TEXT NOT NULL,
    exchange_id TEXT NOT NULL,
    step_index INTEGER NOT NULL,
    processor_id TEXT NOT NULL,
    endpoint_uri TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    duration_ms BIGINT NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE INDEX IF NOT EXISTS idx_audit_steps_exchange_id
    ON audit_steps(exchange_id, step_index ASC);
