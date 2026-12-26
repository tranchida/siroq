CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mediations (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    target_group TEXT NOT NULL DEFAULT 'default',
    status TEXT NOT NULL DEFAULT 'DEPLOYED',
    active_version TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mediation_versions (
    id TEXT PRIMARY KEY,
    mediation_id TEXT NOT NULL REFERENCES mediations(id) ON DELETE CASCADE,
    version TEXT NOT NULL,
    manifest_yaml TEXT NOT NULL,
    bundle_zip BLOB NOT NULL,
    checksum_sha256 TEXT NOT NULL,
    created_by TEXT NOT NULL DEFAULT 'system',
    created_at TEXT NOT NULL,
    UNIQUE(mediation_id, version)
);

CREATE INDEX IF NOT EXISTS idx_mediation_versions_mediation_id
    ON mediation_versions(mediation_id, created_at DESC);

CREATE TABLE IF NOT EXISTS config_entries (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    key TEXT NOT NULL,
    value_enc TEXT NOT NULL,
    is_secret INTEGER NOT NULL DEFAULT 0,
    description TEXT NOT NULL DEFAULT '',
    updated_by TEXT NOT NULL DEFAULT 'system',
    updated_at TEXT NOT NULL,
    UNIQUE(scope, key)
);

CREATE INDEX IF NOT EXISTS idx_config_entries_scope
    ON config_entries(scope);
