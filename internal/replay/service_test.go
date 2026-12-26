package replay

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/engine"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/sqlite"
)

func setupReplayTestHarness(t *testing.T) (
	ctx context.Context,
	brk *broker.Broker,
	st *sqlite.Store,
	seal *crypto.Seal,
	eng *engine.Engine,
	aud *audit.Auditor,
	svc *Service,
) {
	t.Helper()

	var cancel context.CancelFunc
	ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	var err error
	brk, err = broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
		Logger:   logger,
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	t.Cleanup(brk.Close)

	st, err = sqlite.Open(ctx, filepath.Join(t.TempDir(), "replay-test.db"))
	if err != nil {
		t.Fatalf("sqlite.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	seal, err = crypto.NewSealFromString("test-master-key-for-replay")
	if err != nil {
		t.Fatalf("NewSealFromString() error = %v", err)
	}

	aud, err = audit.NewAuditor(audit.AuditorConfig{
		Store:         st,
		Broker:        brk,
		BatchSize:     20,
		FlushInterval: 40 * time.Millisecond,
		PurgeInterval: 1 * time.Hour,
		Logger:        logger,
	})
	if err != nil {
		t.Fatalf("NewAuditor() error = %v", err)
	}
	if err := aud.Start(ctx); err != nil {
		t.Fatalf("aud.Start() error = %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = aud.Stop(stopCtx)
	})

	eng, err = engine.New(engine.Options{
		EngineID:          "eng-replay-svc-1",
		Group:             "default",
		Version:           "0.2.0-test",
		WorkBaseDir:       t.TempDir(),
		Broker:            brk,
		Seal:              seal,
		AuditMode:         audit.ModeStrictAck,
		HeartbeatInterval: 200 * time.Millisecond,
		Logger:            logger,
	})
	if err != nil {
		t.Fatalf("engine.New() error = %v", err)
	}
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("engine.Start() error = %v", err)
	}
	t.Cleanup(eng.Stop)

	svc, err = NewService(st, brk, logger)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	return ctx, brk, st, seal, eng, aud, svc
}

func deployOrderBundle(
	t *testing.T,
	ctx context.Context,
	brk *broker.Broker,
	st store.Store,
	seal *crypto.Seal,
	eng *engine.Engine,
) {
	t.Helper()

	encSec, err := seal.Encrypt("secret-hmac-key-999", "orders:api.key")
	if err != nil {
		t.Fatal(err)
	}
	if err := brk.PutConfigRecord(ctx, broker.ConfigRecord{
		Scope:     "orders",
		Key:       "api.key",
		ValueEnc:  encSec,
		IsSecret:  true,
		UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "routes"), 0o750); err != nil {
		t.Fatal(err)
	}
	manifest := `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: orders
  version: 1.0.0
spec:
  targetGroup: default
  requiredSecrets:
    - api.key
  audit:
    level: ON_ERROR
    maskHeaders:
      - X-Internal-Secret
    maskJsonPaths:
      - $.customer.iban
`
	routeYAML := `- route:
    id: ingest-order
    from:
      uri: "nats:siroq.msg.orders.in"
      steps:
        - setHeader:
            name: "X-Auth-Used"
            constant: "key={{secret:api.key}}"
        - validate:
            simple: "${header.X-Valid} == 'true'"
        - to: "mock:done"
`
	if err := os.WriteFile(filepath.Join(dir, "mediation.yaml"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "routes", "main.yaml"), []byte(routeYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	b, err := bundle.PackDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := st.DeployMediationVersion(ctx, store.DeployMediationParams{
		Name:           "orders",
		TargetGroup:    "default",
		Version:        "1.0.0",
		ManifestYAML:   string(b.ManifestYAML),
		BundleZip:      b.Archive,
		ChecksumSHA256: b.Checksum,
		CreatedBy:      "test",
	}); err != nil {
		t.Fatal(err)
	}

	if err := brk.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: "orders",
		TargetGroup:   "default",
		Version:       "1.0.0",
		DesiredState:  "DEPLOYED",
		Checksum:      b.Checksum,
		Archive:       b.Archive,
		UpdatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	waitForCondition(t, 5*time.Second, func() bool {
		for _, m := range eng.Status().Mediations {
			if m.Name == "orders" && m.Version == "1.0.0" && m.State == "RUNNING" {
				return true
			}
		}
		return false
	})
}

func waitForCondition(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("condition not satisfied within %s", timeout)
}

func TestNewServiceValidation(t *testing.T) {
	t.Parallel()
	if _, err := NewService(nil, &broker.Broker{}, nil); err == nil {
		t.Fatal("expected error for nil store")
	}
	st, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := NewService(st, nil, nil); err == nil {
		t.Fatal("expected error for nil broker")
	}
}

func TestReplayServiceAuditAndDLQEndToEnd(t *testing.T) {
	t.Parallel()

	ctx, brk, st, seal, eng, _, svc := setupReplayTestHarness(t)
	deployOrderBundle(t, ctx, brk, st, seal, eng)

	// Give the NATS Core subscriber inside gocamel a brief moment to attach.
	time.Sleep(100 * time.Millisecond)

	origBody := `{"customer":{"iban":"FR7630006000011234567890189","name":"Alice"},"amount":100}`
	pubMsg := &nats.Msg{
		Subject: "siroq.msg.orders.in",
		Header: nats.Header{
			"Authorization":     []string{"Bearer top-secret"},
			"X-Internal-Secret": []string{"internal-xyz"},
			"X-Valid":           []string{"false"},
			"X-Siroq-Source":    []string{"checkout"},
		},
		Data: []byte(origBody),
	}
	if err := brk.Conn().PublishMsg(pubMsg); err != nil {
		t.Fatalf("PublishMsg() error = %v", err)
	}
	if err := brk.Conn().Flush(); err != nil {
		t.Fatal(err)
	}

	// Wait for DLQ message and persisted masked AuditExchange.
	var dlqMsgs []broker.DLQMessage
	waitForCondition(t, 6*time.Second, func() bool {
		var err error
		dlqMsgs, err = svc.ListDLQ(ctx, "", 10)
		return err == nil && len(dlqMsgs) == 1
	})

	if string(dlqMsgs[0].Body) != origBody {
		t.Fatalf("DLQ payload must remain unmasked, got %s", dlqMsgs[0].Body)
	}

	var origAudit store.AuditExchange
	waitForCondition(t, 6*time.Second, func() bool {
		page, err := st.QueryAuditExchanges(ctx, store.AuditFilter{
			MediationName: "orders",
			Status:        store.AuditStatusDLQ,
		})
		if err != nil || len(page.Exchanges) == 0 {
			return false
		}
		full, err := st.GetAuditExchange(ctx, page.Exchanges[0].ID)
		if err != nil {
			return false
		}
		origAudit = *full
		return true
	})

	if origAudit.HeadersIn["Authorization"] != audit.RedactedValue ||
		origAudit.HeadersIn["X-Internal-Secret"] != audit.RedactedValue {
		t.Fatalf("expected masked audit headers, got %+v", origAudit.HeadersIn)
	}
	if strings.Contains(string(origAudit.BodyInInline), "FR7630006000011234567890189") ||
		!strings.Contains(string(origAudit.BodyInInline), audit.RedactedValue) {
		t.Fatalf("expected masked IBAN in audit body, got %s", origAudit.BodyInInline)
	}
	if len(origAudit.Steps) == 0 {
		t.Fatal("expected MessageHistory steps persisted in audit_steps")
	}

	// 1. Failed DLQ replay must leave original audit status DLQ and keep DLQ message intact.
	failRes, err := svc.ReplayDLQMessage(ctx, DLQReplayRequest{
		Sequence:   dlqMsgs[0].Sequence,
		ReplayedBy: "ops-bob",
	})
	if err != nil {
		t.Fatalf("ReplayDLQMessage(fail) error = %v", err)
	}
	if failRes.Status != store.AuditStatusError {
		t.Fatalf("expected ERROR status on failed replay, got %+v", failRes)
	}

	afterFailOrig, err := st.GetAuditExchange(ctx, origAudit.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterFailOrig.Status != store.AuditStatusDLQ {
		t.Fatalf("original exchange must remain DLQ on failed replay, got %q", afterFailOrig.Status)
	}
	dlqStillHere, err := svc.GetDLQ(ctx, dlqMsgs[0].Sequence)
	if err != nil || dlqStillHere == nil {
		t.Fatalf("expected DLQ message %d to remain after failed replay, got err=%v", dlqMsgs[0].Sequence, err)
	}

	// Wait for the failed replay audit record.
	waitForCondition(t, 6*time.Second, func() bool {
		got, err := st.GetAuditExchange(ctx, failRes.ExchangeID)
		return err == nil && got.Status == store.AuditStatusError && got.ParentExchangeID == origAudit.ID
	})

	// 2. Replay from Audit with OverrideHeaders (including X-DLQ-* and Camel* that must be stripped),
	// OverrideBody, and explicit TargetEngineID.
	overrideBody := []byte(`{"customer":{"iban":"DE89370400440532013000","name":"Alice"},"amount":250}`)
	auditReplayRes, err := svc.ReplayAuditExchange(ctx, AuditReplayRequest{
		ExchangeID:     origAudit.ID,
		ReplayedBy:     "ops-alice",
		Reason:         "fixed validation header and body",
		TargetEngineID: "eng-replay-svc-1",
		OverrideHeaders: map[string]string{
			"X-Valid":         "true",
			"X-DLQ-Injected":  "must-be-stripped",
			"CamelHttpMethod": "POST",
		},
		OverrideBody:    overrideBody,
		HasOverrideBody: true,
	})
	if err != nil {
		t.Fatalf("ReplayAuditExchange() error = %v", err)
	}
	if auditReplayRes.Status != store.AuditStatusOK {
		t.Fatalf("expected OK from ReplayAuditExchange, got %+v", auditReplayRes)
	}

	// Original exchange must now be REPLAYED.
	origAfterAuditReplay, err := st.GetAuditExchange(ctx, origAudit.ID)
	if err != nil {
		t.Fatal(err)
	}
	if origAfterAuditReplay.Status != store.AuditStatusReplayed || origAfterAuditReplay.ReplayedBy != "ops-alice" {
		t.Fatalf("expected original REPLAYED by ops-alice, got %+v", origAfterAuditReplay)
	}

	var childAudit *store.AuditExchange
	waitForCondition(t, 6*time.Second, func() bool {
		got, err := st.GetAuditExchange(ctx, auditReplayRes.ExchangeID)
		if err != nil {
			return false
		}
		childAudit = got
		return true
	})
	if childAudit.Status != store.AuditStatusOK ||
		childAudit.ParentExchangeID != origAudit.ID ||
		childAudit.ReplayedBy != "ops-alice" ||
		childAudit.CorrelationID != origAudit.CorrelationID {
		t.Fatalf("unexpected child audit exchange: %+v", childAudit)
	}
	if _, hasDLQ := childAudit.HeadersIn["X-DLQ-Injected"]; hasDLQ {
		t.Fatalf("expected X-DLQ-Injected stripped from replay headers: %+v", childAudit.HeadersIn)
	}
	if _, hasCamel := childAudit.HeadersIn["CamelHttpMethod"]; hasCamel {
		t.Fatalf("expected CamelHttpMethod stripped from replay headers: %+v", childAudit.HeadersIn)
	}
	if !strings.Contains(string(childAudit.BodyInInline), "250") || strings.Contains(string(childAudit.BodyInInline), "DE89370400440532013000") {
		t.Fatalf("expected overridden body (masked), got %s", childAudit.BodyInInline)
	}

	// 3. Replay from DLQ with OverrideHeaders -> OK and deletes DLQ message (default DeleteOnSuccess=true).
	dlqReplayRes, err := svc.ReplayDLQMessage(ctx, DLQReplayRequest{
		Sequence:        dlqMsgs[0].Sequence,
		ReplayedBy:      "ops-dlq",
		OverrideHeaders: map[string]string{"X-Valid": "true"},
	})
	if err != nil {
		t.Fatalf("ReplayDLQMessage(ok) error = %v", err)
	}
	if dlqReplayRes.Status != store.AuditStatusOK {
		t.Fatalf("expected OK from ReplayDLQMessage, got %+v", dlqReplayRes)
	}

	if _, err := svc.GetDLQ(ctx, dlqMsgs[0].Sequence); !errors.Is(err, broker.ErrNotFound) {
		t.Fatalf("expected DLQ message %d to be deleted after OK replay, got err=%v", dlqMsgs[0].Sequence, err)
	}
	waitForCondition(t, 6*time.Second, func() bool {
		got, err := st.GetAuditExchange(ctx, dlqReplayRes.ExchangeID)
		return err == nil && got.Status == store.AuditStatusOK && got.ParentExchangeID == origAudit.ID
	})
}

func TestReplayServiceDLQBatchAndManagement(t *testing.T) {
	t.Parallel()

	ctx, brk, st, seal, eng, _, svc := setupReplayTestHarness(t)
	deployOrderBundle(t, ctx, brk, st, seal, eng)

	// Publish two DLQ messages: one valid (will succeed), one invalid (will fail).
	if err := brk.PublishDLQ(ctx, broker.DLQSubject("orders", "ingest-order"), nats.Header{
		"X-Siroq-Mediation":      []string{"orders"},
		"X-Siroq-Route-Id":       []string{"ingest-order"},
		"X-Siroq-Exchange-Id":    []string{"dlq-ex-ok"},
		"X-Siroq-Correlation-Id": []string{"dlq-corr-ok"},
		"X-Valid":                []string{"true"},
		"X-DLQ-Error":            []string{"transient timeout"},
		"CamelHttpPath":          []string{"/strip-me"},
	}, []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := brk.PublishDLQ(ctx, broker.DLQSubject("orders", "ingest-order"), nats.Header{
		"X-Siroq-Mediation":      []string{"orders"},
		"X-Siroq-Route-Id":       []string{"ingest-order"},
		"X-Siroq-Exchange-Id":    []string{"dlq-ex-fail"},
		"X-Siroq-Correlation-Id": []string{"dlq-corr-fail"},
		"X-Valid":                []string{"false"},
		"X-DLQ-Error":            []string{"validation failed"},
	}, []byte(`{"id":2}`)); err != nil {
		t.Fatal(err)
	}

	batchRes, err := svc.ReplayDLQBatch(ctx, DLQBatchReplayRequest{
		MediationName: "orders",
		RouteID:       "ingest-order",
		ReplayedBy:    "batch-op",
		Limit:         10,
	})
	if err != nil {
		t.Fatalf("ReplayDLQBatch() error = %v", err)
	}
	if batchRes.Attempted != 2 || batchRes.Succeeded != 1 || batchRes.Failed != 1 {
		t.Fatalf("unexpected batchRes: %+v", batchRes)
	}

	// Only the failed message should remain in SIROQ_DLQ.
	remaining, err := svc.ListDLQ(ctx, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 1 || remaining[0].ExchangeID != "dlq-ex-fail" {
		t.Fatalf("expected only dlq-ex-fail remaining, got %+v", remaining)
	}

	// Test DeleteDLQ & PurgeDLQ.
	if err := svc.DeleteDLQ(ctx, remaining[0].Sequence); err != nil {
		t.Fatalf("DeleteDLQ() error = %v", err)
	}
	afterDel, err := svc.ListDLQ(ctx, "", 10)
	if err != nil || len(afterDel) != 0 {
		t.Fatalf("expected empty DLQ after DeleteDLQ, got %+v (err=%v)", afterDel, err)
	}

	// Publish again and test PurgeDLQ.
	if err := brk.PublishDLQ(ctx, broker.DLQSubject("orders", "ingest-order"), nil, []byte("p1")); err != nil {
		t.Fatal(err)
	}
	if err := svc.PurgeDLQ(ctx, broker.DLQSubject("orders", "ingest-order")); err != nil {
		t.Fatalf("PurgeDLQ() error = %v", err)
	}
	afterPurge, err := svc.ListDLQ(ctx, "", 10)
	if err != nil || len(afterPurge) != 0 {
		t.Fatalf("expected empty DLQ after PurgeDLQ, got %+v (err=%v)", afterPurge, err)
	}
}
