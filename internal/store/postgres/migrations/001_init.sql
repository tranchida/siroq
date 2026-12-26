CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS mediations (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    target_group TEXT NOT NULL DEFAULT 'default',
    status TEXT NOT NULL DEFAULT 'DEPLOYED',
    active_version TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS mediation_versions (
    id TEXT PRIMARY KEY,
    mediation_id TEXT NOT NULL REFERENCES mediations(id) ON DELETE CASCADE,
    version TEXT NOT NULL,
    manifest_yaml TEXT NOT NULL,
    bundle_zip BYTEA NOT NULL,
    checksum_sha256 TEXT NOT NULL,
    created_by TEXT NOT NULL DEFAULT 'system',
    created_at TIMESTAMPTZ NOT NULL,
    UNIQUE(mediation_id, version)
);

CREATE INDEX IF NOT EXISTS idx_mediation_versions_mediation_id
    ON mediation_versions(mediation_id, created_at DESC);

CREATE TABLE IF NOT EXISTS config_entries (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    key TEXT NOT NULL,
    value_enc TEXT NOT NULL,
    is_secret BOOLEAN NOT NULL DEFAULT FALSE,
    description TEXT NOT NULL DEFAULT '',
    updated_by TEXT NOT NULL DEFAULT 'system',
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE(scope, key)
);

CREATE INDEX IF NOT EXISTS idx_config_entries_scope
    ON config_entries(scope);
