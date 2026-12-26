package audit

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/sqlite"
)

func openTestSQLiteStore(t *testing.T) *sqlite.Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "siroq-audit-test.db"))
	if err != nil {
		t.Fatalf("sqlite.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

type failOnceAuditStore struct {
	store.Store
	remainingFails atomic.Int32
}

func (f *failOnceAuditStore) InsertAuditBatch(ctx context.Context, exchanges []store.AuditExchange) error {
	if f.remainingFails.Add(-1) >= 0 {
		return errors.New("simulated transient db failure")
	}
	return f.Store.InsertAuditBatch(ctx, exchanges)
}

func waitForCondition(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}

func TestAuditorConsumeBatchNakAndPoisonPill(t *testing.T) {
	t.Parallel()

	brk := openTestBroker(t)
	realStore := openTestSQLiteStore(t)
	flakyStore := &failOnceAuditStore{Store: realStore}
	flakyStore.remainingFails.Store(1)

	pub := NewPublisher(brk, ModeStrictAck, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer pub.Close(context.Background())

	aud, err := NewAuditor(AuditorConfig{
		Store:         flakyStore,
		Broker:        brk,
		BatchSize:     10,
		FlushInterval: 50 * time.Millisecond,
		PurgeInterval: 1 * time.Hour,
		NakDelay:      100 * time.Millisecond,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAuditor() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := aud.Start(ctx); err != nil {
		t.Fatalf("aud.Start() error = %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := aud.Stop(stopCtx); err != nil {
			t.Errorf("aud.Stop() error = %v", err)
		}
	}()

	// Publish a malformed poison pill directly to SIROQ_AUDIT first.
	if _, err := brk.JetStream().Publish(ctx, broker.AuditSubject("bad", "r0"), []byte("{not-json")); err != nil {
		t.Fatalf("Publish(poison) error = %v", err)
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	evt := Event{
		ID:               "aud-ex-1",
		CorrelationID:    "aud-corr-1",
		MediationName:    "orders",
		MediationVersion: "1.0.0",
		RouteID:          "ingest",
		EngineID:         "eng-1",
		Status:           store.AuditStatusOK,
		StartedAt:        now,
		DurationMs:       15,
		HeadersIn:        map[string]string{"X-Test": "1"},
		BodyInInline:     []byte(`{"ok":true}`),
		BodyInSize:       11,
		CreatedAt:        now,
		Steps: []store.AuditStep{
			{StepIndex: 0, ProcessorID: "step-0", Status: store.AuditStatusOK, DurationMs: 5},
			{StepIndex: 1, ProcessorID: "step-1", Status: store.AuditStatusOK, DurationMs: 10},
		},
	}
	if err := pub.Publish(ctx, evt); err != nil {
		t.Fatalf("pub.Publish() error = %v", err)
	}

	// Wait for initial NakWithDelay recovery and eventual persistence.
	waitForCondition(t, 8*time.Second, func() bool {
		got, err := realStore.GetAuditExchange(ctx, "aud-ex-1")
		return err == nil && got != nil && len(got.Steps) == 2
	})

	got, err := realStore.GetAuditExchange(ctx, "aud-ex-1")
	if err != nil {
		t.Fatalf("GetAuditExchange() error = %v", err)
	}
	if got.MediationName != "orders" || got.Steps[0].ProcessorID != "step-0" || got.Steps[1].ProcessorID != "step-1" {
		t.Fatalf("unexpected persisted exchange: %+v", got)
	}

	// Verify JetStream consumer has no pending/unacked messages left.
	waitForCondition(t, 5*time.Second, func() bool {
		stream, err := brk.JetStream().Stream(ctx, broker.StreamAudit)
		if err != nil {
			return false
		}
		cons, err := stream.Consumer(ctx, defaultConsumerName)
		if err != nil {
			return false
		}
		info, err := cons.Info(ctx)
		if err != nil {
			return false
		}
		return info.NumPending == 0 && info.NumAckPending == 0
	})
}

func TestAuditorPurgeRetentionAndOrphanPayloads(t *testing.T) {
	t.Parallel()

	brk := openTestBroker(t)
	st := openTestSQLiteStore(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Deploy mediations:
	// 1. short-med: retentionDays = 5 (< default 30)
	// 2. long-med: retentionDays = 60 (> default 30)
	// 3. default-med: no retentionDays (uses default 30)
	// 4. empty-ver-med: ActiveVersion "" (must be skipped gracefully)
	if _, _, err := st.DeployMediationVersion(ctx, store.DeployMediationParams{
		Name:           "short-med",
		TargetGroup:    "default",
		Version:        "1.0.0",
		ManifestYAML:   "apiVersion: siroq/v1\nkind: Mediation\nmetadata:\n  name: short-med\n  version: 1.0.0\nspec:\n  audit:\n    retentionDays: 5\n",
		BundleZip:      []byte("zip"),
		ChecksumSHA256: "sum1",
	}); err != nil {
		t.Fatalf("DeployMediationVersion(short-med) error = %v", err)
	}

	if _, _, err := st.DeployMediationVersion(ctx, store.DeployMediationParams{
		Name:           "long-med",
		TargetGroup:    "default",
		Version:        "1.0.0",
		ManifestYAML:   "apiVersion: siroq/v1\nkind: Mediation\nmetadata:\n  name: long-med\n  version: 1.0.0\nspec:\n  audit:\n    retentionDays: 60\n",
		BundleZip:      []byte("zip"),
		ChecksumSHA256: "sum2",
	}); err != nil {
		t.Fatalf("DeployMediationVersion(long-med) error = %v", err)
	}

	if _, _, err := st.DeployMediationVersion(ctx, store.DeployMediationParams{
		Name:           "default-med",
		TargetGroup:    "default",
		Version:        "1.0.0",
		ManifestYAML:   "apiVersion: siroq/v1\nkind: Mediation\nmetadata:\n  name: default-med\n  version: 1.0.0\nspec:\n  audit:\n    level: FULL\n",
		BundleZip:      []byte("zip"),
		ChecksumSHA256: "sum3",
	}); err != nil {
		t.Fatalf("DeployMediationVersion(default-med) error = %v", err)
	}

	// Upload Claim-Check payloads for exchanges that will be purged and one that survives.
	for _, ref := range []string{"short-old.in", "default-old.out", "long-mid.in", "long-old.in"} {
		if err := brk.PutPayload(ctx, ref, []byte("payload-"+ref)); err != nil {
			t.Fatalf("PutPayload(%s) error = %v", ref, err)
		}
	}

	now := time.Now().UTC()
	batch := []store.AuditExchange{
		{
			ID: "short-old", CorrelationID: "c1", MediationName: "short-med", MediationVersion: "1.0.0",
			RouteID: "r1", EngineID: "e1", Status: store.AuditStatusOK,
			StartedAt: now.AddDate(0, 0, -10), CreatedAt: now.AddDate(0, 0, -10), BodyInRef: "short-old.in",
		},
		{
			ID: "short-fresh", CorrelationID: "c2", MediationName: "short-med", MediationVersion: "1.0.0",
			RouteID: "r1", EngineID: "e1", Status: store.AuditStatusOK,
			StartedAt: now.AddDate(0, 0, -2), CreatedAt: now.AddDate(0, 0, -2),
		},
		{
			ID: "long-mid", CorrelationID: "c3", MediationName: "long-med", MediationVersion: "1.0.0",
			RouteID: "r1", EngineID: "e1", Status: store.AuditStatusOK,
			StartedAt: now.AddDate(0, 0, -45), CreatedAt: now.AddDate(0, 0, -45), BodyInRef: "long-mid.in",
		},
		{
			ID: "long-old", CorrelationID: "c4", MediationName: "long-med", MediationVersion: "1.0.0",
			RouteID: "r1", EngineID: "e1", Status: store.AuditStatusOK,
			StartedAt: now.AddDate(0, 0, -65), CreatedAt: now.AddDate(0, 0, -65), BodyInRef: "long-old.in",
		},
		{
			ID: "default-old", CorrelationID: "c5", MediationName: "default-med", MediationVersion: "1.0.0",
			RouteID: "r1", EngineID: "e1", Status: store.AuditStatusOK,
			StartedAt: now.AddDate(0, 0, -40), CreatedAt: now.AddDate(0, 0, -40), BodyOutRef: "default-old.out",
		},
		{
			ID: "orphan-old", CorrelationID: "c6", MediationName: "deleted-med", MediationVersion: "1.0.0",
			RouteID: "r1", EngineID: "e1", Status: store.AuditStatusOK,
			StartedAt: now.AddDate(0, 0, -70), CreatedAt: now.AddDate(0, 0, -70),
		},
	}
	if err := st.InsertAuditBatch(ctx, batch); err != nil {
		t.Fatalf("InsertAuditBatch() error = %v", err)
	}

	aud, err := NewAuditor(AuditorConfig{
		Store:                st,
		Broker:               brk,
		DefaultRetentionDays: 30,
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAuditor() error = %v", err)
	}

	res, err := aud.RunPurgeOnce(ctx)
	if err != nil {
		t.Fatalf("RunPurgeOnce() error = %v", err)
	}
	if res.DeletedExchanges != 4 {
		t.Fatalf("DeletedExchanges = %d, want 4 (short-old, long-old, default-old, orphan-old)", res.DeletedExchanges)
	}

	// Surviving records: short-fresh and long-mid.
	if _, err := st.GetAuditExchange(ctx, "short-fresh"); err != nil {
		t.Fatalf("expected short-fresh to survive, got %v", err)
	}
	if _, err := st.GetAuditExchange(ctx, "long-mid"); err != nil {
		t.Fatalf("expected long-mid (45d < 60d custom retention) to survive, got %v", err)
	}

	// Purged records: short-old, long-old, default-old, orphan-old.
	for _, id := range []string{"short-old", "long-old", "default-old", "orphan-old"} {
		if _, err := st.GetAuditExchange(ctx, id); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected %s to be purged (ErrNotFound), got %v", id, err)
		}
	}

	// Orphaned payloads deleted from Object Store, surviving payload kept.
	for _, ref := range []string{"short-old.in", "default-old.out", "long-old.in"} {
		if _, err := brk.GetPayload(ctx, ref); !errors.Is(err, broker.ErrNotFound) {
			t.Fatalf("expected payload %s deleted, got %v", ref, err)
		}
	}
	if _, err := brk.GetPayload(ctx, "long-mid.in"); err != nil {
		t.Fatalf("expected surviving payload long-mid.in to remain, got %v", err)
	}
}
