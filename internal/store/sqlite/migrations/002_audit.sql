CREATE TABLE IF NOT EXISTS audit_exchanges (
    id TEXT PRIMARY KEY,
    correlation_id TEXT NOT NULL,
    parent_exchange_id TEXT NOT NULL DEFAULT '',
    mediation_name TEXT NOT NULL,
    mediation_version TEXT NOT NULL DEFAULT '',
    route_id TEXT NOT NULL,
    engine_id TEXT NOT NULL DEFAULT '',
    source_app TEXT NOT NULL DEFAULT '',
    message_type TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    started_at TEXT NOT NULL,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    from_uri TEXT NOT NULL DEFAULT '',
    error_type TEXT NOT NULL DEFAULT '',
    error_message TEXT NOT NULL DEFAULT '',
    headers_in_json TEXT NOT NULL DEFAULT '{}',
    headers_out_json TEXT NOT NULL DEFAULT '{}',
    body_in_inline BLOB,
    body_in_ref TEXT NOT NULL DEFAULT '',
    body_in_size INTEGER NOT NULL DEFAULT 0,
    body_out_inline BLOB,
    body_out_ref TEXT NOT NULL DEFAULT '',
    body_out_size INTEGER NOT NULL DEFAULT 0,
    replayed_by TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_exchanges_started_at
    ON audit_exchanges(started_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_created_at
    ON audit_exchanges(created_at);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_correlation_id
    ON audit_exchanges(correlation_id);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_parent_exchange_id
    ON audit_exchanges(parent_exchange_id);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_mediation_started
    ON audit_exchanges(mediation_name, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_audit_exchanges_status_started
    ON audit_exchanges(status, started_at DESC);

CREATE TABLE IF NOT EXISTS audit_steps (
    id TEXT PRIMARY KEY,
    exchange_id TEXT NOT NULL REFERENCES audit_exchanges(id) ON DELETE CASCADE,
    step_index INTEGER NOT NULL,
    processor_id TEXT NOT NULL,
    endpoint_uri TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_steps_exchange_id
    ON audit_steps(exchange_id, step_index ASC);
