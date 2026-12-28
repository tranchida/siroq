package sqlite

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/tranchida/siroq/internal/store"
	_ "modernc.org/sqlite"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Store implements store.Store backed by pure-Go SQLite in WAL mode.
type Store struct {
	db *sql.DB
}

// Open opens (or creates) a SQLite database at dbPath, configures WAL mode and
// foreign keys, and applies embedded schema migrations.
func Open(ctx context.Context, dbPath string) (*Store, error) {
	if dbPath == "" {
		return nil, errors.New("sqlite database path must not be empty")
	}

	if dbPath != ":memory:" && !strings.HasPrefix(dbPath, "file:") {
		dir := filepath.Dir(dbPath)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, fmt.Errorf("creating sqlite directory %s: %w", dir, err)
		}
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("opening sqlite database %s: %w", dbPath, err)
	}

	// Single writer connection eliminates SQLITE_BUSY contention under concurrent tests/requests.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)

	pragmas := []string{
		"PRAGMA journal_mode = WAL;",
		"PRAGMA busy_timeout = 5000;",
		"PRAGMA synchronous = NORMAL;",
		"PRAGMA foreign_keys = ON;",
	}
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("applying sqlite pragma %q: %w", p, err)
		}
	}

	s := &Store{db: db}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("running sqlite migrations: %w", err)
	}

	return s, nil
}

func (s *Store) migrate(ctx context.Context) error {
	entries, err := migrationsFS.ReadDir("migrations")
	if err != nil {
		return fmt.Errorf("reading migrations directory: %w", err)
	}

	var files []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		files = append(files, entry.Name())
	}
	sort.Strings(files)

	applied := make(map[int]bool)
	var tableName string
	err = s.db.QueryRowContext(
		ctx,
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations'`,
	).Scan(&tableName)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("checking schema_migrations table: %w", err)
	}
	if err == nil {
		rows, err := s.db.QueryContext(ctx, `SELECT version FROM schema_migrations`)
		if err != nil {
			return fmt.Errorf("querying schema_migrations: %w", err)
		}
		for rows.Next() {
			var v int
			if err := rows.Scan(&v); err != nil {
				_ = rows.Close()
				return fmt.Errorf("scanning schema_migrations version: %w", err)
			}
			applied[v] = true
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("iterating schema_migrations: %w", err)
		}
		_ = rows.Close()
	}

	for _, name := range files {
		version, err := parseMigrationVersion(name)
		if err != nil {
			return fmt.Errorf("parsing migration filename %s: %w", name, err)
		}
		if applied[version] {
			continue
		}

		sqlBytes, err := migrationsFS.ReadFile("migrations/" + name)
		if err != nil {
			return fmt.Errorf("reading %s: %w", name, err)
		}

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("beginning migration %s transaction: %w", name, err)
		}
		if _, err := tx.ExecContext(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("executing %s: %w", name, err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT OR IGNORE INTO schema_migrations(version, applied_at) VALUES(?, ?)`,
			version,
			time.Now().UTC().Format(time.RFC3339Nano),
		); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("recording migration version %d (%s): %w", version, name, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("committing migration %s: %w", name, err)
		}
	}
	return nil
}

func parseMigrationVersion(filename string) (int, error) {
	prefix, _, ok := strings.Cut(filename, "_")
	if !ok {
		prefix = strings.TrimSuffix(filename, ".sql")
	}
	version, err := strconv.Atoi(prefix)
	if err != nil || version <= 0 {
		return 0, fmt.Errorf("invalid migration version prefix %q", prefix)
	}
	return version, nil
}

// Close closes the underlying database pool.
func (s *Store) Close() error {
	return s.db.Close()
}

// DeployMediationVersion atomically creates or updates a mediation and records a new immutable version.
func (s *Store) DeployMediationVersion(
	ctx context.Context,
	p store.DeployMediationParams,
) (*store.Mediation, *store.MediationVersion, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("beginning deploy transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	createdBy := p.CreatedBy
	if createdBy == "" {
		createdBy = "system"
	}

	var med store.Mediation
	var createdStr, updatedStr string
	err = tx.QueryRowContext(
		ctx,
		`SELECT id, name, description, target_group, status, active_version, created_at, updated_at
		 FROM mediations WHERE name = ?`,
		p.Name,
	).Scan(
		&med.ID,
		&med.Name,
		&med.Description,
		&med.TargetGroup,
		&med.Status,
		&med.ActiveVersion,
		&createdStr,
		&updatedStr,
	)

	if errors.Is(err, sql.ErrNoRows) {
		med = store.Mediation{
			ID:            uuid.NewString(),
			Name:          p.Name,
			Description:   p.Description,
			TargetGroup:   p.TargetGroup,
			Status:        store.StatusDeployed,
			ActiveVersion: p.Version,
			CreatedAt:     now,
			UpdatedAt:     now,
		}
		_, err = tx.ExecContext(
			ctx,
			`INSERT INTO mediations(id, name, description, target_group, status, active_version, created_at, updated_at)
			 VALUES(?, ?, ?, ?, ?, ?, ?, ?)`,
			med.ID,
			med.Name,
			med.Description,
			med.TargetGroup,
			med.Status,
			med.ActiveVersion,
			nowStr,
			nowStr,
		)
		if err != nil {
			return nil, nil, fmt.Errorf("inserting mediation %s: %w", p.Name, err)
		}
	} else if err != nil {
		return nil, nil, fmt.Errorf("querying mediation %s: %w", p.Name, err)
	} else {
		med.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
		med.Description = p.Description
		med.TargetGroup = p.TargetGroup
		med.Status = store.StatusDeployed
		med.ActiveVersion = p.Version
		med.UpdatedAt = now

		_, err = tx.ExecContext(
			ctx,
			`UPDATE mediations
			 SET description = ?, target_group = ?, status = ?, active_version = ?, updated_at = ?
			 WHERE id = ?`,
			med.Description,
			med.TargetGroup,
			med.Status,
			med.ActiveVersion,
			nowStr,
			med.ID,
		)
		if err != nil {
			return nil, nil, fmt.Errorf("updating mediation %s: %w", p.Name, err)
		}
	}

	ver := store.MediationVersion{
		ID:             uuid.NewString(),
		MediationID:    med.ID,
		MediationName:  med.Name,
		Version:        p.Version,
		ManifestYAML:   p.ManifestYAML,
		BundleZip:      p.BundleZip,
		ChecksumSHA256: p.ChecksumSHA256,
		CreatedBy:      createdBy,
		CreatedAt:      now,
	}

	// Replace version snapshot if redeploying same version tag, or insert a fresh version.
	_, err = tx.ExecContext(
		ctx,
		`INSERT INTO mediation_versions(id, mediation_id, version, manifest_yaml, bundle_zip, checksum_sha256, created_by, created_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(mediation_id, version) DO UPDATE SET
			manifest_yaml = excluded.manifest_yaml,
			bundle_zip = excluded.bundle_zip,
			checksum_sha256 = excluded.checksum_sha256,
			created_by = excluded.created_by,
			created_at = excluded.created_at`,
		ver.ID,
		ver.MediationID,
		ver.Version,
		ver.ManifestYAML,
		ver.BundleZip,
		ver.ChecksumSHA256,
		ver.CreatedBy,
		nowStr,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("saving mediation version %s@%s: %w", p.Name, p.Version, err)
	}

	if err := tx.Commit(); err != nil {
		return nil, nil, fmt.Errorf("committing deploy transaction: %w", err)
	}

	return &med, &ver, nil
}

// GetMediation loads a single mediation by name.
func (s *Store) GetMediation(ctx context.Context, name string) (*store.Mediation, error) {
	var med store.Mediation
	var createdStr, updatedStr string
	err := s.db.QueryRowContext(
		ctx,
		`SELECT id, name, description, target_group, status, active_version, created_at, updated_at
		 FROM mediations WHERE name = ?`,
		name,
	).Scan(
		&med.ID,
		&med.Name,
		&med.Description,
		&med.TargetGroup,
		&med.Status,
		&med.ActiveVersion,
		&createdStr,
		&updatedStr,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("mediation %s: %w", name, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting mediation %s: %w", name, err)
	}
	med.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
	med.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updatedStr)
	return &med, nil
}

// ListMediations returns all mediations sorted by name.
func (s *Store) ListMediations(ctx context.Context) ([]store.Mediation, error) {
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT id, name, description, target_group, status, active_version, created_at, updated_at
		 FROM mediations ORDER BY name ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("listing mediations: %w", err)
	}
	defer rows.Close()

	mediations := []store.Mediation{}
	for rows.Next() {
		var med store.Mediation
		var createdStr, updatedStr string
		if err := rows.Scan(
			&med.ID,
			&med.Name,
			&med.Description,
			&med.TargetGroup,
			&med.Status,
			&med.ActiveVersion,
			&createdStr,
			&updatedStr,
		); err != nil {
			return nil, fmt.Errorf("scanning mediation row: %w", err)
		}
		med.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
		med.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updatedStr)
		mediations = append(mediations, med)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating mediations: %w", err)
	}
	return mediations, nil
}

// ListMediationVersions returns all stored versions for a mediation, newest first.
func (s *Store) ListMediationVersions(ctx context.Context, mediationName string) ([]store.MediationVersion, error) {
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT v.id, v.mediation_id, m.name, v.version, v.manifest_yaml, v.checksum_sha256, v.created_by, v.created_at
		 FROM mediation_versions v
		 JOIN mediations m ON m.id = v.mediation_id
		 WHERE m.name = ?
		 ORDER BY v.created_at DESC`,
		mediationName,
	)
	if err != nil {
		return nil, fmt.Errorf("listing versions for %s: %w", mediationName, err)
	}
	defer rows.Close()

	versions := []store.MediationVersion{}
	for rows.Next() {
		var v store.MediationVersion
		var createdStr string
		if err := rows.Scan(
			&v.ID,
			&v.MediationID,
			&v.MediationName,
			&v.Version,
			&v.ManifestYAML,
			&v.ChecksumSHA256,
			&v.CreatedBy,
			&createdStr,
		); err != nil {
			return nil, fmt.Errorf("scanning version row: %w", err)
		}
		v.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
		versions = append(versions, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating versions: %w", err)
	}
	return versions, nil
}

// GetMediationVersion returns a specific version including its ZIP archive bytes.
func (s *Store) GetMediationVersion(ctx context.Context, mediationName, version string) (*store.MediationVersion, error) {
	var v store.MediationVersion
	var createdStr string
	err := s.db.QueryRowContext(
		ctx,
		`SELECT v.id, v.mediation_id, m.name, v.version, v.manifest_yaml, v.bundle_zip, v.checksum_sha256, v.created_by, v.created_at
		 FROM mediation_versions v
		 JOIN mediations m ON m.id = v.mediation_id
		 WHERE m.name = ? AND v.version = ?`,
		mediationName,
		version,
	).Scan(
		&v.ID,
		&v.MediationID,
		&v.MediationName,
		&v.Version,
		&v.ManifestYAML,
		&v.BundleZip,
		&v.ChecksumSHA256,
		&v.CreatedBy,
		&createdStr,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("mediation version %s@%s: %w", mediationName, version, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting mediation version %s@%s: %w", mediationName, version, err)
	}
	v.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
	return &v, nil
}

// SetMediationActiveVersion switches a mediation to an existing stored version (used for rollback).
func (s *Store) SetMediationActiveVersion(
	ctx context.Context,
	mediationName, version, status string,
) (*store.Mediation, *store.MediationVersion, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("beginning rollback transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var ver store.MediationVersion
	var verCreatedStr string
	err = tx.QueryRowContext(
		ctx,
		`SELECT v.id, v.mediation_id, m.name, v.version, v.manifest_yaml, v.bundle_zip, v.checksum_sha256, v.created_by, v.created_at
		 FROM mediation_versions v
		 JOIN mediations m ON m.id = v.mediation_id
		 WHERE m.name = ? AND v.version = ?`,
		mediationName,
		version,
	).Scan(
		&ver.ID,
		&ver.MediationID,
		&ver.MediationName,
		&ver.Version,
		&ver.ManifestYAML,
		&ver.BundleZip,
		&ver.ChecksumSHA256,
		&ver.CreatedBy,
		&verCreatedStr,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, fmt.Errorf("mediation version %s@%s: %w", mediationName, version, store.ErrNotFound)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("loading target version %s@%s: %w", mediationName, version, err)
	}
	ver.CreatedAt, _ = time.Parse(time.RFC3339Nano, verCreatedStr)

	now := time.Now().UTC()
	_, err = tx.ExecContext(
		ctx,
		`UPDATE mediations SET active_version = ?, status = ?, updated_at = ? WHERE id = ?`,
		version,
		status,
		now.Format(time.RFC3339Nano),
		ver.MediationID,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("updating active version for %s: %w", mediationName, err)
	}

	var med store.Mediation
	var createdStr, updatedStr string
	err = tx.QueryRowContext(
		ctx,
		`SELECT id, name, description, target_group, status, active_version, created_at, updated_at
		 FROM mediations WHERE id = ?`,
		ver.MediationID,
	).Scan(
		&med.ID,
		&med.Name,
		&med.Description,
		&med.TargetGroup,
		&med.Status,
		&med.ActiveVersion,
		&createdStr,
		&updatedStr,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("reloading mediation %s: %w", mediationName, err)
	}
	med.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
	med.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updatedStr)

	if err := tx.Commit(); err != nil {
		return nil, nil, fmt.Errorf("committing active version update: %w", err)
	}
	return &med, &ver, nil
}

// SetMediationStatus updates the desired status (DEPLOYED / STOPPED) of a mediation.
func (s *Store) SetMediationStatus(ctx context.Context, mediationName, status string) (*store.Mediation, error) {
	now := time.Now().UTC()
	res, err := s.db.ExecContext(
		ctx,
		`UPDATE mediations SET status = ?, updated_at = ? WHERE name = ?`,
		status,
		now.Format(time.RFC3339Nano),
		mediationName,
	)
	if err != nil {
		return nil, fmt.Errorf("updating status of %s: %w", mediationName, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("reading rows affected: %w", err)
	}
	if affected == 0 {
		return nil, fmt.Errorf("mediation %s: %w", mediationName, store.ErrNotFound)
	}
	return s.GetMediation(ctx, mediationName)
}

// DeleteMediation removes a mediation and all of its versions.
func (s *Store) DeleteMediation(ctx context.Context, mediationName string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM mediations WHERE name = ?`, mediationName)
	if err != nil {
		return fmt.Errorf("deleting mediation %s: %w", mediationName, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("reading rows affected: %w", err)
	}
	if affected == 0 {
		return fmt.Errorf("mediation %s: %w", mediationName, store.ErrNotFound)
	}
	return nil
}

// UpsertConfigEntry inserts or updates a scoped configuration entry or encrypted secret.
func (s *Store) UpsertConfigEntry(ctx context.Context, entry store.ConfigEntry) (*store.ConfigEntry, error) {
	if entry.Scope == "" {
		entry.Scope = "global"
	}
	if entry.UpdatedBy == "" {
		entry.UpdatedBy = "system"
	}
	if entry.ID == "" {
		entry.ID = uuid.NewString()
	}
	now := time.Now().UTC()
	entry.UpdatedAt = now

	isSecretInt := 0
	if entry.IsSecret {
		isSecretInt = 1
	}

	_, err := s.db.ExecContext(
		ctx,
		`INSERT INTO config_entries(id, scope, key, value_enc, is_secret, description, updated_by, updated_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(scope, key) DO UPDATE SET
			value_enc = excluded.value_enc,
			is_secret = excluded.is_secret,
			description = excluded.description,
			updated_by = excluded.updated_by,
			updated_at = excluded.updated_at`,
		entry.ID,
		entry.Scope,
		entry.Key,
		entry.ValueEnc,
		isSecretInt,
		entry.Description,
		entry.UpdatedBy,
		now.Format(time.RFC3339Nano),
	)
	if err != nil {
		return nil, fmt.Errorf("upserting config %s/%s: %w", entry.Scope, entry.Key, err)
	}

	return s.GetConfigEntry(ctx, entry.Scope, entry.Key)
}

// GetConfigEntry loads a single config entry by scope and key.
func (s *Store) GetConfigEntry(ctx context.Context, scope, key string) (*store.ConfigEntry, error) {
	var e store.ConfigEntry
	var isSecretInt int
	var updatedStr string
	err := s.db.QueryRowContext(
		ctx,
		`SELECT id, scope, key, value_enc, is_secret, description, updated_by, updated_at
		 FROM config_entries WHERE scope = ? AND key = ?`,
		scope,
		key,
	).Scan(
		&e.ID,
		&e.Scope,
		&e.Key,
		&e.ValueEnc,
		&isSecretInt,
		&e.Description,
		&e.UpdatedBy,
		&updatedStr,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("config %s/%s: %w", scope, key, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting config %s/%s: %w", scope, key, err)
	}
	e.IsSecret = isSecretInt != 0
	e.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updatedStr)
	return &e, nil
}

// ListConfigEntries returns all config entries, optionally filtered by scope when non-empty.
func (s *Store) ListConfigEntries(ctx context.Context, scope string) ([]store.ConfigEntry, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if scope == "" {
		rows, err = s.db.QueryContext(
			ctx,
			`SELECT id, scope, key, value_enc, is_secret, description, updated_by, updated_at
			 FROM config_entries ORDER BY scope ASC, key ASC`,
		)
	} else {
		rows, err = s.db.QueryContext(
			ctx,
			`SELECT id, scope, key, value_enc, is_secret, description, updated_by, updated_at
			 FROM config_entries WHERE scope = ? ORDER BY key ASC`,
			scope,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("listing config entries: %w", err)
	}
	defer rows.Close()

	entries := []store.ConfigEntry{}
	for rows.Next() {
		var e store.ConfigEntry
		var isSecretInt int
		var updatedStr string
		if err := rows.Scan(
			&e.ID,
			&e.Scope,
			&e.Key,
			&e.ValueEnc,
			&isSecretInt,
			&e.Description,
			&e.UpdatedBy,
			&updatedStr,
		); err != nil {
			return nil, fmt.Errorf("scanning config row: %w", err)
		}
		e.IsSecret = isSecretInt != 0
		e.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updatedStr)
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating config entries: %w", err)
	}
	return entries, nil
}

// DeleteConfigEntry deletes a configuration entry by scope and key.
func (s *Store) DeleteConfigEntry(ctx context.Context, scope, key string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM config_entries WHERE scope = ? AND key = ?`, scope, key)
	if err != nil {
		return fmt.Errorf("deleting config %s/%s: %w", scope, key, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("reading rows affected: %w", err)
	}
	if affected == 0 {
		return fmt.Errorf("config %s/%s: %w", scope, key, store.ErrNotFound)
	}
	return nil
}

const sqliteAuditTimeLayout = "2006-01-02T15:04:05.000000000Z"

func formatAuditTime(t time.Time) string {
	return t.UTC().Format(sqliteAuditTimeLayout)
}

func parseAuditTime(s string) time.Time {
	t, _ := time.Parse(time.RFC3339Nano, s)
	return t.UTC()
}

func marshalHeadersJSON(h map[string]string) (string, error) {
	if len(h) == 0 {
		return "{}", nil
	}
	raw, err := json.Marshal(h)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func unmarshalHeadersJSON(raw string) map[string]string {
	if raw == "" || raw == "{}" || raw == "null" {
		return map[string]string{}
	}
	var out map[string]string
	if err := json.Unmarshal([]byte(raw), &out); err != nil || out == nil {
		return map[string]string{}
	}
	return out
}

func escapeLike(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return s
}

// InsertAuditBatch persists a batch of audit exchanges and their steps idempotently.
func (s *Store) InsertAuditBatch(ctx context.Context, exchanges []store.AuditExchange) error {
	if len(exchanges) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning audit batch transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmtEx, err := tx.PrepareContext(
		ctx,
		`INSERT INTO audit_exchanges (
			id, correlation_id, parent_exchange_id, mediation_name, mediation_version,
			route_id, engine_id, source_app, message_type, status,
			started_at, duration_ms, from_uri, error_type, error_message,
			headers_in_json, headers_out_json, body_in_inline, body_in_ref, body_in_size,
			body_out_inline, body_out_ref, body_out_size, replayed_by, created_at
		) VALUES (
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?
		) ON CONFLICT(id) DO NOTHING`,
	)
	if err != nil {
		return fmt.Errorf("preparing audit_exchanges insert: %w", err)
	}
	defer stmtEx.Close()

	stmtStep, err := tx.PrepareContext(
		ctx,
		`INSERT INTO audit_steps (
			id, exchange_id, step_index, processor_id, endpoint_uri,
			status, duration_ms, error_message, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO NOTHING`,
	)
	if err != nil {
		return fmt.Errorf("preparing audit_steps insert: %w", err)
	}
	defer stmtStep.Close()

	for i := range exchanges {
		ex := exchanges[i]
		if ex.ID == "" {
			ex.ID = uuid.NewString()
		}
		startedAt := ex.StartedAt.UTC()
		createdAt := ex.CreatedAt.UTC()
		if createdAt.IsZero() {
			if !startedAt.IsZero() {
				createdAt = startedAt
			} else {
				createdAt = time.Now().UTC()
			}
		}
		if startedAt.IsZero() {
			startedAt = createdAt
		}

		headersInJSON, err := marshalHeadersJSON(ex.HeadersIn)
		if err != nil {
			return fmt.Errorf("marshaling headers_in for %s: %w", ex.ID, err)
		}
		headersOutJSON, err := marshalHeadersJSON(ex.HeadersOut)
		if err != nil {
			return fmt.Errorf("marshaling headers_out for %s: %w", ex.ID, err)
		}

		res, err := stmtEx.ExecContext(
			ctx,
			ex.ID,
			ex.CorrelationID,
			ex.ParentExchangeID,
			ex.MediationName,
			ex.MediationVersion,
			ex.RouteID,
			ex.EngineID,
			ex.SourceApp,
			ex.MessageType,
			ex.Status,
			formatAuditTime(startedAt),
			ex.DurationMs,
			ex.FromURI,
			ex.ErrorType,
			ex.ErrorMessage,
			headersInJSON,
			headersOutJSON,
			ex.BodyInInline,
			ex.BodyInRef,
			ex.BodyInSize,
			ex.BodyOutInline,
			ex.BodyOutRef,
			ex.BodyOutSize,
			ex.ReplayedBy,
			formatAuditTime(createdAt),
		)
		if err != nil {
			return fmt.Errorf("inserting audit exchange %s: %w", ex.ID, err)
		}

		affected, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("reading audit exchange rows affected for %s: %w", ex.ID, err)
		}
		if affected == 0 {
			// Duplicate exchange already persisted; skip step inserts to keep idempotency exact.
			continue
		}

		for j := range ex.Steps {
			step := ex.Steps[j]
			if step.ID == "" {
				step.ID = uuid.NewString()
			}
			step.ExchangeID = ex.ID
			if step.CreatedAt.IsZero() {
				step.CreatedAt = createdAt
			} else {
				step.CreatedAt = step.CreatedAt.UTC()
			}

			if _, err := stmtStep.ExecContext(
				ctx,
				step.ID,
				step.ExchangeID,
				step.StepIndex,
				step.ProcessorID,
				step.EndpointURI,
				step.Status,
				step.DurationMs,
				step.ErrorMessage,
				formatAuditTime(step.CreatedAt),
			); err != nil {
				return fmt.Errorf("inserting audit step %s for exchange %s: %w", step.ID, ex.ID, err)
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing audit batch: %w", err)
	}
	return nil
}

// GetAuditExchange loads a single audit exchange by ID along with its ordered steps.
func (s *Store) GetAuditExchange(ctx context.Context, id string) (*store.AuditExchange, error) {
	var ex store.AuditExchange
	var startedStr, createdStr string
	var headersInJSON, headersOutJSON string

	err := s.db.QueryRowContext(
		ctx,
		`SELECT
			id, correlation_id, parent_exchange_id, mediation_name, mediation_version,
			route_id, engine_id, source_app, message_type, status,
			started_at, duration_ms, from_uri, error_type, error_message,
			headers_in_json, headers_out_json, body_in_inline, body_in_ref, body_in_size,
			body_out_inline, body_out_ref, body_out_size, replayed_by, created_at
		 FROM audit_exchanges WHERE id = ?`,
		id,
	).Scan(
		&ex.ID,
		&ex.CorrelationID,
		&ex.ParentExchangeID,
		&ex.MediationName,
		&ex.MediationVersion,
		&ex.RouteID,
		&ex.EngineID,
		&ex.SourceApp,
		&ex.MessageType,
		&ex.Status,
		&startedStr,
		&ex.DurationMs,
		&ex.FromURI,
		&ex.ErrorType,
		&ex.ErrorMessage,
		&headersInJSON,
		&headersOutJSON,
		&ex.BodyInInline,
		&ex.BodyInRef,
		&ex.BodyInSize,
		&ex.BodyOutInline,
		&ex.BodyOutRef,
		&ex.BodyOutSize,
		&ex.ReplayedBy,
		&createdStr,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("audit exchange %s: %w", id, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting audit exchange %s: %w", id, err)
	}

	ex.StartedAt = parseAuditTime(startedStr)
	ex.CreatedAt = parseAuditTime(createdStr)
	ex.HeadersIn = unmarshalHeadersJSON(headersInJSON)
	ex.HeadersOut = unmarshalHeadersJSON(headersOutJSON)

	rows, err := s.db.QueryContext(
		ctx,
		`SELECT id, exchange_id, step_index, processor_id, endpoint_uri, status, duration_ms, error_message, created_at
		 FROM audit_steps
		 WHERE exchange_id = ?
		 ORDER BY step_index ASC`,
		id,
	)
	if err != nil {
		return nil, fmt.Errorf("querying audit steps for %s: %w", id, err)
	}
	defer rows.Close()

	steps := []store.AuditStep{}
	for rows.Next() {
		var step store.AuditStep
		var stepCreatedStr string
		if err := rows.Scan(
			&step.ID,
			&step.ExchangeID,
			&step.StepIndex,
			&step.ProcessorID,
			&step.EndpointURI,
			&step.Status,
			&step.DurationMs,
			&step.ErrorMessage,
			&stepCreatedStr,
		); err != nil {
			return nil, fmt.Errorf("scanning audit step for %s: %w", id, err)
		}
		step.CreatedAt = parseAuditTime(stepCreatedStr)
		steps = append(steps, step)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating audit steps for %s: %w", id, err)
	}
	ex.Steps = steps
	return &ex, nil
}

// QueryAuditExchanges searches audit exchanges matching filter with pagination and total count.
func (s *Store) QueryAuditExchanges(ctx context.Context, filter store.AuditFilter) (*store.AuditPage, error) {
	var clauses []string
	var args []any

	if filter.CorrelationID != "" {
		clauses = append(clauses, "correlation_id = ?")
		args = append(args, filter.CorrelationID)
	}
	if filter.ParentExchangeID != "" {
		clauses = append(clauses, "parent_exchange_id = ?")
		args = append(args, filter.ParentExchangeID)
	}
	if filter.MediationName != "" {
		clauses = append(clauses, "mediation_name = ?")
		args = append(args, filter.MediationName)
	}
	if filter.RouteID != "" {
		clauses = append(clauses, "route_id = ?")
		args = append(args, filter.RouteID)
	}
	if filter.EngineID != "" {
		clauses = append(clauses, "engine_id = ?")
		args = append(args, filter.EngineID)
	}
	if filter.SourceApp != "" {
		clauses = append(clauses, "source_app = ?")
		args = append(args, filter.SourceApp)
	}
	if filter.MessageType != "" {
		clauses = append(clauses, "message_type = ?")
		args = append(args, filter.MessageType)
	}
	if filter.Status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, filter.Status)
	}
	if !filter.From.IsZero() {
		clauses = append(clauses, "started_at >= ?")
		args = append(args, formatAuditTime(filter.From))
	}
	if !filter.To.IsZero() {
		clauses = append(clauses, "started_at <= ?")
		args = append(args, formatAuditTime(filter.To))
	}
	if filter.HeaderKey != "" {
		if filter.HeaderValue != "" {
			clauses = append(clauses, "EXISTS (SELECT 1 FROM json_each(headers_in_json) WHERE key = ? AND value = ?)")
			args = append(args, filter.HeaderKey, filter.HeaderValue)
		} else {
			clauses = append(clauses, "EXISTS (SELECT 1 FROM json_each(headers_in_json) WHERE key = ?)")
			args = append(args, filter.HeaderKey)
		}
	}
	if filter.Search != "" {
		pattern := "%" + escapeLike(strings.ToLower(filter.Search)) + "%"
		clauses = append(
			clauses,
			`(LOWER(id) LIKE ? ESCAPE '\' OR LOWER(correlation_id) LIKE ? ESCAPE '\' OR LOWER(mediation_name) LIKE ? ESCAPE '\' OR LOWER(route_id) LIKE ? ESCAPE '\' OR LOWER(from_uri) LIKE ? ESCAPE '\' OR LOWER(error_message) LIKE ? ESCAPE '\')`,
		)
		args = append(args, pattern, pattern, pattern, pattern, pattern, pattern)
	}

	whereSQL := ""
	if len(clauses) > 0 {
		whereSQL = " WHERE " + strings.Join(clauses, " AND ")
	}

	var total int64
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM audit_exchanges"+whereSQL, args...).Scan(&total); err != nil {
		return nil, fmt.Errorf("counting audit exchanges: %w", err)
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	} else if limit > 1000 {
		limit = 1000
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	queryArgs := make([]any, 0, len(args)+2)
	queryArgs = append(queryArgs, args...)
	queryArgs = append(queryArgs, limit, offset)

	rows, err := s.db.QueryContext(
		ctx,
		`SELECT
			id, correlation_id, parent_exchange_id, mediation_name, mediation_version,
			route_id, engine_id, source_app, message_type, status,
			started_at, duration_ms, from_uri, error_type, error_message,
			headers_in_json, headers_out_json, body_in_inline, body_in_ref, body_in_size,
			body_out_inline, body_out_ref, body_out_size, replayed_by, created_at
		 FROM audit_exchanges`+whereSQL+` ORDER BY started_at DESC, id DESC LIMIT ? OFFSET ?`,
		queryArgs...,
	)
	if err != nil {
		return nil, fmt.Errorf("querying audit exchanges: %w", err)
	}
	defer rows.Close()

	exchanges := []store.AuditExchange{}
	for rows.Next() {
		var ex store.AuditExchange
		var startedStr, createdStr string
		var headersInJSON, headersOutJSON string
		if err := rows.Scan(
			&ex.ID,
			&ex.CorrelationID,
			&ex.ParentExchangeID,
			&ex.MediationName,
			&ex.MediationVersion,
			&ex.RouteID,
			&ex.EngineID,
			&ex.SourceApp,
			&ex.MessageType,
			&ex.Status,
			&startedStr,
			&ex.DurationMs,
			&ex.FromURI,
			&ex.ErrorType,
			&ex.ErrorMessage,
			&headersInJSON,
			&headersOutJSON,
			&ex.BodyInInline,
			&ex.BodyInRef,
			&ex.BodyInSize,
			&ex.BodyOutInline,
			&ex.BodyOutRef,
			&ex.BodyOutSize,
			&ex.ReplayedBy,
			&createdStr,
		); err != nil {
			return nil, fmt.Errorf("scanning audit exchange row: %w", err)
		}
		ex.StartedAt = parseAuditTime(startedStr)
		ex.CreatedAt = parseAuditTime(createdStr)
		ex.HeadersIn = unmarshalHeadersJSON(headersInJSON)
		ex.HeadersOut = unmarshalHeadersJSON(headersOutJSON)
		exchanges = append(exchanges, ex)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating audit exchanges: %w", err)
	}

	return &store.AuditPage{
		Exchanges: exchanges,
		Total:     total,
	}, nil
}

// CountAuditByStatus returns the number of persisted audit exchanges grouped by status
// in a single query.
func (s *Store) CountAuditByStatus(ctx context.Context) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT status, COUNT(*) FROM audit_exchanges GROUP BY status`)
	if err != nil {
		return nil, fmt.Errorf("counting audit exchanges by status: %w", err)
	}
	defer rows.Close()

	counts := make(map[string]int64, 4)
	for rows.Next() {
		var status string
		var cnt int64
		if err := rows.Scan(&status, &cnt); err != nil {
			return nil, fmt.Errorf("scanning audit status count: %w", err)
		}
		counts[status] = cnt
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating audit status counts: %w", err)
	}
	return counts, nil
}

// MarkAuditExchangeReplayed marks an existing audit exchange as REPLAYED.
func (s *Store) MarkAuditExchangeReplayed(ctx context.Context, id, replayedBy string) error {
	res, err := s.db.ExecContext(
		ctx,
		`UPDATE audit_exchanges SET status = ?, replayed_by = ? WHERE id = ?`,
		store.AuditStatusReplayed,
		replayedBy,
		id,
	)
	if err != nil {
		return fmt.Errorf("marking audit exchange %s replayed: %w", id, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("reading rows affected: %w", err)
	}
	if affected == 0 {
		return fmt.Errorf("audit exchange %s: %w", id, store.ErrNotFound)
	}
	return nil
}

// PurgeAuditBefore deletes audit exchanges created strictly before cutoff (optionally scoped to mediationName)
// and returns the number of deleted exchanges alongside deduplicated external payload references.
func (s *Store) PurgeAuditBefore(ctx context.Context, cutoff time.Time, mediationName string) (*store.PurgeResult, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning purge transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cutoffStr := formatAuditTime(cutoff)
	whereSQL := "created_at < ?"
	args := []any{cutoffStr}
	if mediationName != "" {
		whereSQL += " AND mediation_name = ?"
		args = append(args, mediationName)
	}

	rows, err := tx.QueryContext(
		ctx,
		`SELECT body_in_ref, body_out_ref
		 FROM audit_exchanges
		 WHERE `+whereSQL+` AND (body_in_ref <> '' OR body_out_ref <> '')`,
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("collecting payload refs before purge: %w", err)
	}

	refSet := make(map[string]struct{})
	for rows.Next() {
		var inRef, outRef string
		if err := rows.Scan(&inRef, &outRef); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scanning payload refs: %w", err)
		}
		if inRef != "" {
			refSet[inRef] = struct{}{}
		}
		if outRef != "" {
			refSet[outRef] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterating payload refs: %w", err)
	}
	_ = rows.Close()

	res, err := tx.ExecContext(ctx, "DELETE FROM audit_exchanges WHERE "+whereSQL, args...)
	if err != nil {
		return nil, fmt.Errorf("deleting expired audit exchanges: %w", err)
	}
	deleted, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("reading purged row count: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing purge transaction: %w", err)
	}

	var refs []string
	if len(refSet) > 0 {
		refs = make([]string, 0, len(refSet))
		for r := range refSet {
			refs = append(refs, r)
		}
		sort.Strings(refs)
	}

	return &store.PurgeResult{
		DeletedExchanges:   deleted,
		DeletedPayloadRefs: refs,
	}, nil
}
