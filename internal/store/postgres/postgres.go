package postgres

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/tranchida/siroq/internal/store"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Store implements store.Store backed by PostgreSQL via pure-Go pgxpool.
type Store struct {
	pool       *pgxpool.Pool
	partMu     sync.RWMutex
	partitions map[string]bool
}

var _ store.Store = (*Store)(nil)

// Open connects to PostgreSQL using dsn, configures the connection pool, and applies embedded migrations.
func Open(ctx context.Context, dsn string) (*Store, error) {
	return OpenWithSchema(ctx, dsn, "")
}

// OpenWithSchema connects to PostgreSQL using dsn, optionally creating and scoping all pooled connections
// to schema via search_path, then applies embedded schema migrations.
func OpenWithSchema(ctx context.Context, dsn, schema string) (*Store, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("postgres dsn must not be empty")
	}

	if schema != "" {
		bootCfg, err := pgx.ParseConfig(dsn)
		if err != nil {
			return nil, fmt.Errorf("parsing postgres bootstrap dsn: %w", err)
		}
		bootConn, err := pgx.ConnectConfig(ctx, bootCfg)
		if err != nil {
			return nil, fmt.Errorf("connecting postgres bootstrap connection: %w", err)
		}
		_, execErr := bootConn.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize())
		closeErr := bootConn.Close(ctx)
		if execErr != nil {
			return nil, fmt.Errorf("creating postgres schema %q: %w", schema, execErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("closing postgres bootstrap connection: %w", closeErr)
		}
	}

	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parsing postgres pool dsn: %w", err)
	}
	poolCfg.MaxConns = 25
	poolCfg.MinConns = 2
	poolCfg.MaxConnLifetime = 5 * time.Minute
	poolCfg.MaxConnIdleTime = 1 * time.Minute
	if schema != "" {
		if poolCfg.ConnConfig.RuntimeParams == nil {
			poolCfg.ConnConfig.RuntimeParams = make(map[string]string)
		}
		poolCfg.ConnConfig.RuntimeParams["search_path"] = pgx.Identifier{schema}.Sanitize() + ",public"
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("creating postgres pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pinging postgres: %w", err)
	}

	s := &Store{
		pool:       pool,
		partitions: make(map[string]bool),
	}
	if err := s.migrate(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("running postgres migrations: %w", err)
	}
	return s, nil
}

// Close closes the underlying PostgreSQL connection pool.
func (s *Store) Close() error {
	s.pool.Close()
	return nil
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
	var hasMigrationsTable bool
	err = s.pool.QueryRow(
		ctx,
		`SELECT EXISTS (
			SELECT 1 FROM pg_tables
			WHERE schemaname = current_schema() AND tablename = 'schema_migrations'
		)`,
	).Scan(&hasMigrationsTable)
	if err != nil {
		return fmt.Errorf("checking schema_migrations table: %w", err)
	}

	if hasMigrationsTable {
		rows, err := s.pool.Query(ctx, `SELECT version FROM schema_migrations`)
		if err != nil {
			return fmt.Errorf("querying schema_migrations: %w", err)
		}
		for rows.Next() {
			var v int
			if err := rows.Scan(&v); err != nil {
				rows.Close()
				return fmt.Errorf("scanning schema_migrations version: %w", err)
			}
			applied[v] = true
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("iterating schema_migrations: %w", err)
		}
		rows.Close()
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

		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("beginning migration %s transaction: %w", name, err)
		}
		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("executing %s: %w", name, err)
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO schema_migrations(version, applied_at) VALUES($1, $2) ON CONFLICT (version) DO NOTHING`,
			version,
			time.Now().UTC(),
		); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("recording migration version %d (%s): %w", version, name, err)
		}
		if err := tx.Commit(ctx); err != nil {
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

// DeployMediationVersion atomically creates or updates a mediation and records a new immutable version.
func (s *Store) DeployMediationVersion(
	ctx context.Context,
	p store.DeployMediationParams,
) (*store.Mediation, *store.MediationVersion, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("beginning deploy transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	now := time.Now().UTC()
	createdBy := p.CreatedBy
	if createdBy == "" {
		createdBy = "system"
	}

	var med store.Mediation
	err = tx.QueryRow(
		ctx,
		`SELECT id, name, description, target_group, status, active_version, created_at, updated_at
		 FROM mediations WHERE name = $1`,
		p.Name,
	).Scan(
		&med.ID,
		&med.Name,
		&med.Description,
		&med.TargetGroup,
		&med.Status,
		&med.ActiveVersion,
		&med.CreatedAt,
		&med.UpdatedAt,
	)

	if errors.Is(err, pgx.ErrNoRows) {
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
		_, err = tx.Exec(
			ctx,
			`INSERT INTO mediations(id, name, description, target_group, status, active_version, created_at, updated_at)
			 VALUES($1, $2, $3, $4, $5, $6, $7, $8)`,
			med.ID,
			med.Name,
			med.Description,
			med.TargetGroup,
			med.Status,
			med.ActiveVersion,
			med.CreatedAt,
			med.UpdatedAt,
		)
		if err != nil {
			return nil, nil, fmt.Errorf("inserting mediation %s: %w", p.Name, err)
		}
	} else if err != nil {
		return nil, nil, fmt.Errorf("querying mediation %s: %w", p.Name, err)
	} else {
		med.CreatedAt = med.CreatedAt.UTC()
		med.Description = p.Description
		med.TargetGroup = p.TargetGroup
		med.Status = store.StatusDeployed
		med.ActiveVersion = p.Version
		med.UpdatedAt = now

		_, err = tx.Exec(
			ctx,
			`UPDATE mediations
			 SET description = $1, target_group = $2, status = $3, active_version = $4, updated_at = $5
			 WHERE id = $6`,
			med.Description,
			med.TargetGroup,
			med.Status,
			med.ActiveVersion,
			med.UpdatedAt,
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

	_, err = tx.Exec(
		ctx,
		`INSERT INTO mediation_versions(id, mediation_id, version, manifest_yaml, bundle_zip, checksum_sha256, created_by, created_at)
		 VALUES($1, $2, $3, $4, $5, $6, $7, $8)
		 ON CONFLICT (mediation_id, version) DO UPDATE SET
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
		ver.CreatedAt,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("saving mediation version %s@%s: %w", p.Name, p.Version, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("committing deploy transaction: %w", err)
	}
	return &med, &ver, nil
}

// GetMediation loads a single mediation by name.
func (s *Store) GetMediation(ctx context.Context, name string) (*store.Mediation, error) {
	var med store.Mediation
	err := s.pool.QueryRow(
		ctx,
		`SELECT id, name, description, target_group, status, active_version, created_at, updated_at
		 FROM mediations WHERE name = $1`,
		name,
	).Scan(
		&med.ID,
		&med.Name,
		&med.Description,
		&med.TargetGroup,
		&med.Status,
		&med.ActiveVersion,
		&med.CreatedAt,
		&med.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("mediation %s: %w", name, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting mediation %s: %w", name, err)
	}
	med.CreatedAt = med.CreatedAt.UTC()
	med.UpdatedAt = med.UpdatedAt.UTC()
	return &med, nil
}

// ListMediations returns all mediations sorted by name.
func (s *Store) ListMediations(ctx context.Context) ([]store.Mediation, error) {
	rows, err := s.pool.Query(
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
		if err := rows.Scan(
			&med.ID,
			&med.Name,
			&med.Description,
			&med.TargetGroup,
			&med.Status,
			&med.ActiveVersion,
			&med.CreatedAt,
			&med.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scanning mediation row: %w", err)
		}
		med.CreatedAt = med.CreatedAt.UTC()
		med.UpdatedAt = med.UpdatedAt.UTC()
		mediations = append(mediations, med)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating mediations: %w", err)
	}
	return mediations, nil
}

// ListMediationVersions returns all stored versions for a mediation, newest first.
func (s *Store) ListMediationVersions(ctx context.Context, mediationName string) ([]store.MediationVersion, error) {
	rows, err := s.pool.Query(
		ctx,
		`SELECT v.id, v.mediation_id, m.name, v.version, v.manifest_yaml, v.checksum_sha256, v.created_by, v.created_at
		 FROM mediation_versions v
		 JOIN mediations m ON m.id = v.mediation_id
		 WHERE m.name = $1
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
		if err := rows.Scan(
			&v.ID,
			&v.MediationID,
			&v.MediationName,
			&v.Version,
			&v.ManifestYAML,
			&v.ChecksumSHA256,
			&v.CreatedBy,
			&v.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scanning version row: %w", err)
		}
		v.CreatedAt = v.CreatedAt.UTC()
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
	err := s.pool.QueryRow(
		ctx,
		`SELECT v.id, v.mediation_id, m.name, v.version, v.manifest_yaml, v.bundle_zip, v.checksum_sha256, v.created_by, v.created_at
		 FROM mediation_versions v
		 JOIN mediations m ON m.id = v.mediation_id
		 WHERE m.name = $1 AND v.version = $2`,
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
		&v.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("mediation version %s@%s: %w", mediationName, version, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting mediation version %s@%s: %w", mediationName, version, err)
	}
	v.CreatedAt = v.CreatedAt.UTC()
	return &v, nil
}

// SetMediationActiveVersion switches a mediation to an existing stored version (used for rollback).
func (s *Store) SetMediationActiveVersion(
	ctx context.Context,
	mediationName, version, status string,
) (*store.Mediation, *store.MediationVersion, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("beginning rollback transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var ver store.MediationVersion
	err = tx.QueryRow(
		ctx,
		`SELECT v.id, v.mediation_id, m.name, v.version, v.manifest_yaml, v.bundle_zip, v.checksum_sha256, v.created_by, v.created_at
		 FROM mediation_versions v
		 JOIN mediations m ON m.id = v.mediation_id
		 WHERE m.name = $1 AND v.version = $2`,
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
		&ver.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, fmt.Errorf("mediation version %s@%s: %w", mediationName, version, store.ErrNotFound)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("loading target version %s@%s: %w", mediationName, version, err)
	}
	ver.CreatedAt = ver.CreatedAt.UTC()

	now := time.Now().UTC()
	if _, err := tx.Exec(
		ctx,
		`UPDATE mediations SET active_version = $1, status = $2, updated_at = $3 WHERE id = $4`,
		version,
		status,
		now,
		ver.MediationID,
	); err != nil {
		return nil, nil, fmt.Errorf("updating active version for %s: %w", mediationName, err)
	}

	var med store.Mediation
	err = tx.QueryRow(
		ctx,
		`SELECT id, name, description, target_group, status, active_version, created_at, updated_at
		 FROM mediations WHERE id = $1`,
		ver.MediationID,
	).Scan(
		&med.ID,
		&med.Name,
		&med.Description,
		&med.TargetGroup,
		&med.Status,
		&med.ActiveVersion,
		&med.CreatedAt,
		&med.UpdatedAt,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("reloading mediation %s: %w", mediationName, err)
	}
	med.CreatedAt = med.CreatedAt.UTC()
	med.UpdatedAt = med.UpdatedAt.UTC()

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("committing active version update: %w", err)
	}
	return &med, &ver, nil
}

// SetMediationStatus updates the desired status (DEPLOYED / STOPPED) of a mediation.
func (s *Store) SetMediationStatus(ctx context.Context, mediationName, status string) (*store.Mediation, error) {
	now := time.Now().UTC()
	tag, err := s.pool.Exec(
		ctx,
		`UPDATE mediations SET status = $1, updated_at = $2 WHERE name = $3`,
		status,
		now,
		mediationName,
	)
	if err != nil {
		return nil, fmt.Errorf("updating status of %s: %w", mediationName, err)
	}
	if tag.RowsAffected() == 0 {
		return nil, fmt.Errorf("mediation %s: %w", mediationName, store.ErrNotFound)
	}
	return s.GetMediation(ctx, mediationName)
}

// DeleteMediation removes a mediation and all of its versions.
func (s *Store) DeleteMediation(ctx context.Context, mediationName string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM mediations WHERE name = $1`, mediationName)
	if err != nil {
		return fmt.Errorf("deleting mediation %s: %w", mediationName, err)
	}
	if tag.RowsAffected() == 0 {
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

	_, err := s.pool.Exec(
		ctx,
		`INSERT INTO config_entries(id, scope, key, value_enc, is_secret, description, updated_by, updated_at)
		 VALUES($1, $2, $3, $4, $5, $6, $7, $8)
		 ON CONFLICT (scope, key) DO UPDATE SET
			value_enc = excluded.value_enc,
			is_secret = excluded.is_secret,
			description = excluded.description,
			updated_by = excluded.updated_by,
			updated_at = excluded.updated_at`,
		entry.ID,
		entry.Scope,
		entry.Key,
		entry.ValueEnc,
		entry.IsSecret,
		entry.Description,
		entry.UpdatedBy,
		now,
	)
	if err != nil {
		return nil, fmt.Errorf("upserting config %s/%s: %w", entry.Scope, entry.Key, err)
	}
	return s.GetConfigEntry(ctx, entry.Scope, entry.Key)
}

// GetConfigEntry loads a single config entry by scope and key.
func (s *Store) GetConfigEntry(ctx context.Context, scope, key string) (*store.ConfigEntry, error) {
	var e store.ConfigEntry
	err := s.pool.QueryRow(
		ctx,
		`SELECT id, scope, key, value_enc, is_secret, description, updated_by, updated_at
		 FROM config_entries WHERE scope = $1 AND key = $2`,
		scope,
		key,
	).Scan(
		&e.ID,
		&e.Scope,
		&e.Key,
		&e.ValueEnc,
		&e.IsSecret,
		&e.Description,
		&e.UpdatedBy,
		&e.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("config %s/%s: %w", scope, key, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting config %s/%s: %w", scope, key, err)
	}
	e.UpdatedAt = e.UpdatedAt.UTC()
	return &e, nil
}

// ListConfigEntries returns all config entries, optionally filtered by scope when non-empty.
func (s *Store) ListConfigEntries(ctx context.Context, scope string) ([]store.ConfigEntry, error) {
	var (
		rows pgx.Rows
		err  error
	)
	if scope == "" {
		rows, err = s.pool.Query(
			ctx,
			`SELECT id, scope, key, value_enc, is_secret, description, updated_by, updated_at
			 FROM config_entries ORDER BY scope ASC, key ASC`,
		)
	} else {
		rows, err = s.pool.Query(
			ctx,
			`SELECT id, scope, key, value_enc, is_secret, description, updated_by, updated_at
			 FROM config_entries WHERE scope = $1 ORDER BY key ASC`,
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
		if err := rows.Scan(
			&e.ID,
			&e.Scope,
			&e.Key,
			&e.ValueEnc,
			&e.IsSecret,
			&e.Description,
			&e.UpdatedBy,
			&e.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scanning config row: %w", err)
		}
		e.UpdatedAt = e.UpdatedAt.UTC()
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating config entries: %w", err)
	}
	return entries, nil
}

// DeleteConfigEntry deletes a configuration entry by scope and key.
func (s *Store) DeleteConfigEntry(ctx context.Context, scope, key string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM config_entries WHERE scope = $1 AND key = $2`, scope, key)
	if err != nil {
		return fmt.Errorf("deleting config %s/%s: %w", scope, key, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("config %s/%s: %w", scope, key, store.ErrNotFound)
	}
	return nil
}

func (s *Store) ensurePartition(ctx context.Context, t time.Time) error {
	utc := t.UTC()
	monthStart := time.Date(utc.Year(), utc.Month(), 1, 0, 0, 0, 0, time.UTC)
	suffix := monthStart.Format("2006_01")

	s.partMu.RLock()
	exists := s.partitions[suffix]
	s.partMu.RUnlock()
	if exists {
		return nil
	}

	s.partMu.Lock()
	defer s.partMu.Unlock()
	if s.partitions[suffix] {
		return nil
	}

	monthEnd := monthStart.AddDate(0, 1, 0)
	fromLiteral := monthStart.Format("2006-01-02T15:04:05Z")
	toLiteral := monthEnd.Format("2006-01-02T15:04:05Z")

	exPart := pgx.Identifier{"audit_exchanges_" + suffix}.Sanitize()
	stepPart := pgx.Identifier{"audit_steps_" + suffix}.Sanitize()

	if _, err := s.pool.Exec(
		ctx,
		fmt.Sprintf(
			`CREATE TABLE IF NOT EXISTS %s PARTITION OF audit_exchanges FOR VALUES FROM ('%s') TO ('%s')`,
			exPart,
			fromLiteral,
			toLiteral,
		),
	); err != nil {
		return fmt.Errorf("creating partition %s: %w", exPart, err)
	}

	if _, err := s.pool.Exec(
		ctx,
		fmt.Sprintf(
			`CREATE TABLE IF NOT EXISTS %s PARTITION OF audit_steps FOR VALUES FROM ('%s') TO ('%s')`,
			stepPart,
			fromLiteral,
			toLiteral,
		),
	); err != nil {
		return fmt.Errorf("creating partition %s: %w", stepPart, err)
	}

	s.partitions[suffix] = true
	return nil
}

func marshalHeadersJSON(h map[string]string) ([]byte, error) {
	if len(h) == 0 {
		return []byte("{}"), nil
	}
	return json.Marshal(h)
}

func unmarshalHeadersJSON(raw []byte) map[string]string {
	if len(raw) == 0 {
		return map[string]string{}
	}
	var out map[string]string
	if err := json.Unmarshal(raw, &out); err != nil || out == nil {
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

// InsertAuditBatch persists a batch of audit exchanges and their steps idempotently,
// ensuring target monthly partitions exist for all timestamps in the batch.
func (s *Store) InsertAuditBatch(ctx context.Context, exchanges []store.AuditExchange) error {
	if len(exchanges) == 0 {
		return nil
	}

	normalized := make([]store.AuditExchange, len(exchanges))
	months := make(map[string]time.Time)

	for i := range exchanges {
		ex := exchanges[i]
		if ex.ID == "" {
			ex.ID = uuid.NewString()
		}
		ex.StartedAt = ex.StartedAt.UTC()
		ex.CreatedAt = ex.CreatedAt.UTC()
		if ex.CreatedAt.IsZero() {
			if !ex.StartedAt.IsZero() {
				ex.CreatedAt = ex.StartedAt
			} else {
				ex.CreatedAt = time.Now().UTC()
			}
		}
		if ex.StartedAt.IsZero() {
			ex.StartedAt = ex.CreatedAt
		}

		months[ex.CreatedAt.Format("2006_01")] = ex.CreatedAt

		if len(ex.Steps) > 0 {
			steps := make([]store.AuditStep, len(ex.Steps))
			for j := range ex.Steps {
				step := ex.Steps[j]
				if step.ID == "" {
					step.ID = uuid.NewString()
				}
				step.ExchangeID = ex.ID
				if step.CreatedAt.IsZero() {
					step.CreatedAt = ex.CreatedAt
				} else {
					step.CreatedAt = step.CreatedAt.UTC()
				}
				months[step.CreatedAt.Format("2006_01")] = step.CreatedAt
				steps[j] = step
			}
			ex.Steps = steps
		}
		normalized[i] = ex
	}

	for _, t := range months {
		if err := s.ensurePartition(ctx, t); err != nil {
			return err
		}
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning audit batch transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	exBatch := &pgx.Batch{}
	for i := range normalized {
		ex := &normalized[i]
		headersInJSON, err := marshalHeadersJSON(ex.HeadersIn)
		if err != nil {
			return fmt.Errorf("marshaling headers_in for %s: %w", ex.ID, err)
		}
		headersOutJSON, err := marshalHeadersJSON(ex.HeadersOut)
		if err != nil {
			return fmt.Errorf("marshaling headers_out for %s: %w", ex.ID, err)
		}

		exBatch.Queue(
			`INSERT INTO audit_exchanges (
				id, correlation_id, parent_exchange_id, mediation_name, mediation_version,
				route_id, engine_id, source_app, message_type, status,
				started_at, duration_ms, from_uri, error_type, error_message,
				headers_in_json, headers_out_json, body_in_inline, body_in_ref, body_in_size,
				body_out_inline, body_out_ref, body_out_size, replayed_by, created_at
			) VALUES (
				$1, $2, $3, $4, $5,
				$6, $7, $8, $9, $10,
				$11, $12, $13, $14, $15,
				$16::jsonb, $17::jsonb, $18, $19, $20,
				$21, $22, $23, $24, $25
			) ON CONFLICT (id, created_at) DO NOTHING`,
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
			ex.StartedAt,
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
			ex.CreatedAt,
		)
	}

	br := tx.SendBatch(ctx, exBatch)
	inserted := make([]bool, len(normalized))
	for i := range normalized {
		tag, err := br.Exec()
		if err != nil {
			_ = br.Close()
			return fmt.Errorf("inserting audit exchange %s: %w", normalized[i].ID, err)
		}
		inserted[i] = tag.RowsAffected() > 0
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("closing exchange batch results: %w", err)
	}

	stepBatch := &pgx.Batch{}
	for i := range normalized {
		if !inserted[i] {
			continue
		}
		for j := range normalized[i].Steps {
			step := &normalized[i].Steps[j]
			stepBatch.Queue(
				`INSERT INTO audit_steps (
					id, exchange_id, step_index, processor_id, endpoint_uri,
					status, duration_ms, error_message, created_at
				) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
				ON CONFLICT (id, created_at) DO NOTHING`,
				step.ID,
				step.ExchangeID,
				step.StepIndex,
				step.ProcessorID,
				step.EndpointURI,
				step.Status,
				step.DurationMs,
				step.ErrorMessage,
				step.CreatedAt,
			)
		}
	}

	if stepBatch.Len() > 0 {
		sbr := tx.SendBatch(ctx, stepBatch)
		for k := 0; k < stepBatch.Len(); k++ {
			if _, err := sbr.Exec(); err != nil {
				_ = sbr.Close()
				return fmt.Errorf("inserting audit step batch item %d: %w", k, err)
			}
		}
		if err := sbr.Close(); err != nil {
			return fmt.Errorf("closing step batch results: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing audit batch: %w", err)
	}
	return nil
}

// GetAuditExchange loads a single audit exchange by ID along with its ordered steps.
func (s *Store) GetAuditExchange(ctx context.Context, id string) (*store.AuditExchange, error) {
	var ex store.AuditExchange
	var headersInRaw, headersOutRaw []byte

	err := s.pool.QueryRow(
		ctx,
		`SELECT
			id, correlation_id, parent_exchange_id, mediation_name, mediation_version,
			route_id, engine_id, source_app, message_type, status,
			started_at, duration_ms, from_uri, error_type, error_message,
			headers_in_json, headers_out_json, body_in_inline, body_in_ref, body_in_size,
			body_out_inline, body_out_ref, body_out_size, replayed_by, created_at
		 FROM audit_exchanges WHERE id = $1`,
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
		&ex.StartedAt,
		&ex.DurationMs,
		&ex.FromURI,
		&ex.ErrorType,
		&ex.ErrorMessage,
		&headersInRaw,
		&headersOutRaw,
		&ex.BodyInInline,
		&ex.BodyInRef,
		&ex.BodyInSize,
		&ex.BodyOutInline,
		&ex.BodyOutRef,
		&ex.BodyOutSize,
		&ex.ReplayedBy,
		&ex.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("audit exchange %s: %w", id, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting audit exchange %s: %w", id, err)
	}

	ex.StartedAt = ex.StartedAt.UTC()
	ex.CreatedAt = ex.CreatedAt.UTC()
	ex.HeadersIn = unmarshalHeadersJSON(headersInRaw)
	ex.HeadersOut = unmarshalHeadersJSON(headersOutRaw)

	rows, err := s.pool.Query(
		ctx,
		`SELECT id, exchange_id, step_index, processor_id, endpoint_uri, status, duration_ms, error_message, created_at
		 FROM audit_steps
		 WHERE exchange_id = $1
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
		if err := rows.Scan(
			&step.ID,
			&step.ExchangeID,
			&step.StepIndex,
			&step.ProcessorID,
			&step.EndpointURI,
			&step.Status,
			&step.DurationMs,
			&step.ErrorMessage,
			&step.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scanning audit step for %s: %w", id, err)
		}
		step.CreatedAt = step.CreatedAt.UTC()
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
	nextArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	if filter.CorrelationID != "" {
		clauses = append(clauses, "correlation_id = "+nextArg(filter.CorrelationID))
	}
	if filter.ParentExchangeID != "" {
		clauses = append(clauses, "parent_exchange_id = "+nextArg(filter.ParentExchangeID))
	}
	if filter.MediationName != "" {
		clauses = append(clauses, "mediation_name = "+nextArg(filter.MediationName))
	}
	if filter.RouteID != "" {
		clauses = append(clauses, "route_id = "+nextArg(filter.RouteID))
	}
	if filter.EngineID != "" {
		clauses = append(clauses, "engine_id = "+nextArg(filter.EngineID))
	}
	if filter.SourceApp != "" {
		clauses = append(clauses, "source_app = "+nextArg(filter.SourceApp))
	}
	if filter.MessageType != "" {
		clauses = append(clauses, "message_type = "+nextArg(filter.MessageType))
	}
	if filter.Status != "" {
		clauses = append(clauses, "status = "+nextArg(filter.Status))
	}
	if !filter.From.IsZero() {
		clauses = append(clauses, "started_at >= "+nextArg(filter.From.UTC()))
	}
	if !filter.To.IsZero() {
		clauses = append(clauses, "started_at <= "+nextArg(filter.To.UTC()))
	}
	if filter.HeaderKey != "" {
		if filter.HeaderValue != "" {
			kPh := nextArg(filter.HeaderKey)
			vPh := nextArg(filter.HeaderValue)
			clauses = append(clauses, fmt.Sprintf("headers_in_json @> jsonb_build_object(%s::text, %s::text)", kPh, vPh))
		} else {
			kPh := nextArg(filter.HeaderKey)
			clauses = append(clauses, fmt.Sprintf("headers_in_json ? %s::text", kPh))
		}
	}
	if filter.Search != "" {
		pattern := "%" + escapeLike(filter.Search) + "%"
		ph := nextArg(pattern)
		clauses = append(
			clauses,
			fmt.Sprintf(
				`(id ILIKE %s ESCAPE '\' OR correlation_id ILIKE %s ESCAPE '\' OR mediation_name ILIKE %s ESCAPE '\' OR route_id ILIKE %s ESCAPE '\' OR from_uri ILIKE %s ESCAPE '\' OR error_message ILIKE %s ESCAPE '\')`,
				ph, ph, ph, ph, ph, ph,
			),
		)
	}

	whereSQL := ""
	if len(clauses) > 0 {
		whereSQL = " WHERE " + strings.Join(clauses, " AND ")
	}

	var total int64
	if err := s.pool.QueryRow(ctx, "SELECT COUNT(*) FROM audit_exchanges"+whereSQL, args...).Scan(&total); err != nil {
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

	limitPh := nextArg(limit)
	offsetPh := nextArg(offset)

	rows, err := s.pool.Query(
		ctx,
		`SELECT
			id, correlation_id, parent_exchange_id, mediation_name, mediation_version,
			route_id, engine_id, source_app, message_type, status,
			started_at, duration_ms, from_uri, error_type, error_message,
			headers_in_json, headers_out_json, body_in_inline, body_in_ref, body_in_size,
			body_out_inline, body_out_ref, body_out_size, replayed_by, created_at
		 FROM audit_exchanges`+whereSQL+` ORDER BY started_at DESC, id DESC LIMIT `+limitPh+` OFFSET `+offsetPh,
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("querying audit exchanges: %w", err)
	}
	defer rows.Close()

	exchanges := []store.AuditExchange{}
	for rows.Next() {
		var ex store.AuditExchange
		var headersInRaw, headersOutRaw []byte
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
			&ex.StartedAt,
			&ex.DurationMs,
			&ex.FromURI,
			&ex.ErrorType,
			&ex.ErrorMessage,
			&headersInRaw,
			&headersOutRaw,
			&ex.BodyInInline,
			&ex.BodyInRef,
			&ex.BodyInSize,
			&ex.BodyOutInline,
			&ex.BodyOutRef,
			&ex.BodyOutSize,
			&ex.ReplayedBy,
			&ex.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scanning audit exchange row: %w", err)
		}
		ex.StartedAt = ex.StartedAt.UTC()
		ex.CreatedAt = ex.CreatedAt.UTC()
		ex.HeadersIn = unmarshalHeadersJSON(headersInRaw)
		ex.HeadersOut = unmarshalHeadersJSON(headersOutRaw)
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
	rows, err := s.pool.Query(ctx, `SELECT status, COUNT(*) FROM audit_exchanges GROUP BY status`)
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
	tag, err := s.pool.Exec(
		ctx,
		`UPDATE audit_exchanges SET status = $1, replayed_by = $2 WHERE id = $3`,
		store.AuditStatusReplayed,
		replayedBy,
		id,
	)
	if err != nil {
		return fmt.Errorf("marking audit exchange %s replayed: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("audit exchange %s: %w", id, store.ErrNotFound)
	}
	return nil
}

// PurgeAuditBefore deletes audit exchanges created strictly before cutoff.
// When mediationName is empty, expired monthly partitions of audit_steps and audit_exchanges are
// dropped via DROP TABLE IF EXISTS before deleting any remaining boundary-month rows.
// When mediationName is non-empty, only matching rows are deleted without dropping shared partitions.
func (s *Store) PurgeAuditBefore(ctx context.Context, cutoff time.Time, mediationName string) (*store.PurgeResult, error) {
	cutoffUTC := cutoff.UTC()

	whereSQL := "created_at < $1"
	args := []any{cutoffUTC}
	if mediationName != "" {
		whereSQL += " AND mediation_name = $2"
		args = append(args, mediationName)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("beginning purge transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var totalToDelete int64
	if err := tx.QueryRow(ctx, "SELECT COUNT(*) FROM audit_exchanges WHERE "+whereSQL, args...).Scan(&totalToDelete); err != nil {
		return nil, fmt.Errorf("counting audit exchanges to purge: %w", err)
	}

	rows, err := tx.Query(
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
			rows.Close()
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
		rows.Close()
		return nil, fmt.Errorf("iterating payload refs: %w", err)
	}
	rows.Close()

	var droppedSuffixes []string
	if mediationName == "" {
		partRows, err := tx.Query(
			ctx,
			`SELECT n.nspname, parent.relname, child.relname
			 FROM pg_inherits i
			 JOIN pg_class child ON child.oid = i.inhrelid
			 JOIN pg_class parent ON parent.oid = i.inhparent
			 JOIN pg_namespace n ON n.oid = child.relnamespace
			 WHERE n.nspname = current_schema()
			   AND parent.relname IN ('audit_exchanges', 'audit_steps')`,
		)
		if err != nil {
			return nil, fmt.Errorf("listing audit partitions: %w", err)
		}

		type partTarget struct {
			schema string
			parent string
			child  string
			suffix string
		}
		var toDrop []partTarget
		for partRows.Next() {
			var schemaName, parentName, childName string
			if err := partRows.Scan(&schemaName, &parentName, &childName); err != nil {
				partRows.Close()
				return nil, fmt.Errorf("scanning audit partition row: %w", err)
			}
			prefix := parentName + "_"
			if !strings.HasPrefix(childName, prefix) {
				continue
			}
			suffix := strings.TrimPrefix(childName, prefix)
			monthStart, err := time.Parse("2006_01", suffix)
			if err != nil {
				continue
			}
			monthStart = time.Date(monthStart.Year(), monthStart.Month(), 1, 0, 0, 0, 0, time.UTC)
			monthEnd := monthStart.AddDate(0, 1, 0)
			if !monthEnd.After(cutoffUTC) {
				toDrop = append(toDrop, partTarget{
					schema: schemaName,
					parent: parentName,
					child:  childName,
					suffix: suffix,
				})
			}
		}
		if err := partRows.Err(); err != nil {
			partRows.Close()
			return nil, fmt.Errorf("iterating audit partitions: %w", err)
		}
		partRows.Close()

		// Drop audit_steps partitions before audit_exchanges partitions.
		sort.Slice(toDrop, func(i, j int) bool {
			if toDrop[i].parent != toDrop[j].parent {
				return toDrop[i].parent == "audit_steps"
			}
			return toDrop[i].child < toDrop[j].child
		})

		seenSuffix := make(map[string]struct{})
		for _, pt := range toDrop {
			ident := pgx.Identifier{pt.schema, pt.child}.Sanitize()
			if _, err := tx.Exec(ctx, "DROP TABLE IF EXISTS "+ident); err != nil {
				return nil, fmt.Errorf("dropping expired partition %s: %w", ident, err)
			}
			if _, ok := seenSuffix[pt.suffix]; !ok {
				seenSuffix[pt.suffix] = struct{}{}
				droppedSuffixes = append(droppedSuffixes, pt.suffix)
			}
		}

		if _, err := tx.Exec(ctx, `DELETE FROM audit_steps WHERE created_at < $1`, cutoffUTC); err != nil {
			return nil, fmt.Errorf("deleting boundary audit_steps: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM audit_exchanges WHERE created_at < $1`, cutoffUTC); err != nil {
			return nil, fmt.Errorf("deleting boundary audit_exchanges: %w", err)
		}
	} else {
		if _, err := tx.Exec(
			ctx,
			`DELETE FROM audit_steps
			 WHERE created_at < $1
			   AND exchange_id IN (
				   SELECT id FROM audit_exchanges WHERE created_at < $1 AND mediation_name = $2
			   )`,
			cutoffUTC,
			mediationName,
		); err != nil {
			return nil, fmt.Errorf("deleting mediation audit_steps: %w", err)
		}
		if _, err := tx.Exec(
			ctx,
			`DELETE FROM audit_exchanges WHERE created_at < $1 AND mediation_name = $2`,
			cutoffUTC,
			mediationName,
		); err != nil {
			return nil, fmt.Errorf("deleting mediation audit_exchanges: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("committing purge transaction: %w", err)
	}

	if len(droppedSuffixes) > 0 {
		s.partMu.Lock()
		for _, suffix := range droppedSuffixes {
			delete(s.partitions, suffix)
		}
		s.partMu.Unlock()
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
		DeletedExchanges:   totalToDelete,
		DeletedPayloadRefs: refs,
	}, nil
}
