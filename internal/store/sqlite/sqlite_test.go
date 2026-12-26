package sqlite

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/storetest"
)

func TestSQLiteStoreMediationsAndConfig(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "siroq.db")

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer func() { _ = st.Close() }()

	// Deploy v1.0.0
	med, ver1, err := st.DeployMediationVersion(ctx, store.DeployMediationParams{
		Name:           "orders",
		Description:    "Order sync",
		TargetGroup:    "default",
		Version:        "1.0.0",
		ManifestYAML:   "kind: Mediation",
		BundleZip:      []byte("zip-v1"),
		ChecksumSHA256: "sum1",
		CreatedBy:      "admin",
	})
	if err != nil {
		t.Fatalf("DeployMediationVersion v1 error = %v", err)
	}
	if med.ActiveVersion != "1.0.0" || ver1.Version != "1.0.0" {
		t.Fatalf("unexpected v1 result: med=%+v ver=%+v", med, ver1)
	}

	// Deploy v1.1.0
	med, _, err = st.DeployMediationVersion(ctx, store.DeployMediationParams{
		Name:           "orders",
		Description:    "Order sync v2",
		TargetGroup:    "default",
		Version:        "1.1.0",
		ManifestYAML:   "kind: Mediation",
		BundleZip:      []byte("zip-v2"),
		ChecksumSHA256: "sum2",
		CreatedBy:      "admin",
	})
	if err != nil {
		t.Fatalf("DeployMediationVersion v2 error = %v", err)
	}
	if med.ActiveVersion != "1.1.0" {
		t.Fatalf("active version = %q, want 1.1.0", med.ActiveVersion)
	}

	versions, err := st.ListMediationVersions(ctx, "orders")
	if err != nil {
		t.Fatalf("ListMediationVersions() error = %v", err)
	}
	if len(versions) != 2 {
		t.Fatalf("versions count = %d, want 2", len(versions))
	}

	// Rollback to v1.0.0
	med, rolledVer, err := st.SetMediationActiveVersion(ctx, "orders", "1.0.0", store.StatusDeployed)
	if err != nil {
		t.Fatalf("SetMediationActiveVersion() error = %v", err)
	}
	if med.ActiveVersion != "1.0.0" || string(rolledVer.BundleZip) != "zip-v1" {
		t.Fatalf("unexpected rollback: med=%+v zip=%q", med, string(rolledVer.BundleZip))
	}

	// Config upsert & get
	_, err = st.UpsertConfigEntry(ctx, store.ConfigEntry{
		Scope:    "global",
		Key:      "erp.token",
		ValueEnc: "enc:v1:abc",
		IsSecret: true,
	})
	if err != nil {
		t.Fatalf("UpsertConfigEntry() error = %v", err)
	}

	gotCfg, err := st.GetConfigEntry(ctx, "global", "erp.token")
	if err != nil {
		t.Fatalf("GetConfigEntry() error = %v", err)
	}
	if !gotCfg.IsSecret || gotCfg.ValueEnc != "enc:v1:abc" {
		t.Fatalf("unexpected config entry: %+v", gotCfg)
	}

	if err := st.DeleteMediation(ctx, "orders"); err != nil {
		t.Fatalf("DeleteMediation() error = %v", err)
	}
	if _, err := st.GetMediation(ctx, "orders"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}

func TestSQLiteStoreContract(t *testing.T) {
	t.Parallel()

	storetest.RunStoreSuite(t, func(t *testing.T) store.Store {
		t.Helper()
		ctx := context.Background()
		dbPath := filepath.Join(t.TempDir(), "contract.db")
		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open() error = %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st
	})
}

func TestSQLiteMigrationsOrderedAndReopenIdempotent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "migrate.db")

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("first Open() error = %v", err)
	}
	var count int
	if err := st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("querying schema_migrations: %v", err)
	}
	if count != 2 {
		t.Fatalf("schema_migrations count = %d, want 2", count)
	}
	_ = st.Close()

	// Reopen must skip already applied migrations cleanly.
	st2, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("second Open() error = %v", err)
	}
	defer func() { _ = st2.Close() }()
	if err := st2.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("querying schema_migrations after reopen: %v", err)
	}
	if count != 2 {
		t.Fatalf("schema_migrations count after reopen = %d, want 2", count)
	}
}
