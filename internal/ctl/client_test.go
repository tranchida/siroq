package ctl_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/ctl"
	"github.com/tranchida/siroq/internal/engine"
	"github.com/tranchida/siroq/internal/replay"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/sqlite"
)

func setupClientTestEnv(t *testing.T) (context.Context, *broker.Broker, *sqlite.Store, *ctl.Client) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	brk, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
		Logger:   logger,
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	t.Cleanup(brk.Close)

	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ctl-client-test.db"))
	if err != nil {
		t.Fatalf("sqlite.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	seal, err := crypto.NewSealFromString("ctl-client-test-master-key")
	if err != nil {
		t.Fatalf("NewSealFromString() error = %v", err)
	}

	eng, err := engine.New(engine.Options{
		EngineID:          "ctl-test-eng-1",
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

	svc, err := controlplane.NewService(controlplane.Config{
		Store:  st,
		Broker: brk,
		Seal:   seal,
		Logger: logger,
	})
	if err != nil {
		t.Fatalf("controlplane.NewService() error = %v", err)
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
  audit:
    level: OFF
`
	routeYAML := `- route:
    id: ingest
    from:
      uri: "nats:siroq.msg.orders.ctl.test"
      steps:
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
	if _, err := svc.DeployArchive(ctx, b.Archive, "test"); err != nil {
		t.Fatalf("DeployArchive() error = %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	running := false
	for time.Now().Before(deadline) {
		for _, m := range eng.Status().Mediations {
			if m.Name == "orders" && m.Version == "1.0.0" && m.State == "RUNNING" {
				running = true
				break
			}
		}
		if running {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !running {
		t.Fatal("engine did not become RUNNING in time")
	}

	srv := httptest.NewServer(controlplane.NewHTTPHandler(svc, "0.2.0-test", logger))
	t.Cleanup(srv.Close)

	return ctx, brk, st, ctl.NewClient(srv.URL)
}

func TestClientAuditAndDLQRoundtrips(t *testing.T) {
	t.Parallel()
	ctx, brk, st, client := setupClientTestEnv(t)

	now := time.Now().UTC().Truncate(time.Millisecond)
	if err := st.InsertAuditBatch(ctx, []store.AuditExchange{
		{
			ID:               "ctl-ex-1",
			CorrelationID:    "ctl-corr-1",
			MediationName:    "orders",
			MediationVersion: "1.0.0",
			RouteID:          "ingest",
			EngineID:         "ctl-test-eng-1",
			Status:           store.AuditStatusError,
			StartedAt:        now,
			DurationMs:       4,
			HeadersIn:        map[string]string{"X-Valid": "false"},
			BodyInInline:     []byte(`{"hello":"world"}`),
			BodyInSize:       17,
			BodyOutInline:    []byte("raw-out"),
			BodyOutSize:      7,
			Steps: []store.AuditStep{
				{ID: "ctl-step-1", StepIndex: 0, ProcessorID: "validate1", Status: store.AuditStatusError, DurationMs: 4},
			},
		},
	}); err != nil {
		t.Fatalf("InsertAuditBatch() error = %v", err)
	}

	page, err := client.QueryAudit(ctx, store.AuditFilter{MediationName: "orders", Limit: 10})
	if err != nil {
		t.Fatalf("QueryAudit() error = %v", err)
	}
	if page.Total != 1 || len(page.Exchanges) != 1 || page.Exchanges[0].ID != "ctl-ex-1" {
		t.Fatalf("unexpected QueryAudit result: %+v", page)
	}

	ex, err := client.GetAudit(ctx, "ctl-ex-1")
	if err != nil {
		t.Fatalf("GetAudit() error = %v", err)
	}
	if ex.ID != "ctl-ex-1" || len(ex.Steps) != 1 {
		t.Fatalf("unexpected GetAudit result: %+v", ex)
	}

	inBytes, inCT, err := client.GetAuditPayload(ctx, "ctl-ex-1", "in")
	if err != nil {
		t.Fatalf("GetAuditPayload(in) error = %v", err)
	}
	if !strings.HasPrefix(inCT, "application/json") || string(inBytes) != `{"hello":"world"}` {
		t.Fatalf("unexpected GetAuditPayload(in): ct=%q body=%q", inCT, inBytes)
	}

	outBytes, outCT, err := client.GetAuditPayload(ctx, "ctl-ex-1", "out")
	if err != nil {
		t.Fatalf("GetAuditPayload(out) error = %v", err)
	}
	if outCT != "application/octet-stream" || !bytes.Equal(outBytes, []byte("raw-out")) {
		t.Fatalf("unexpected GetAuditPayload(out): ct=%q body=%q", outCT, outBytes)
	}

	if _, _, err := client.GetAuditPayload(ctx, "ctl-ex-1", "badside"); err == nil || !strings.Contains(err.Error(), "API 400") {
		t.Fatalf("expected API 400 on invalid side, got %v", err)
	}
	if _, err := client.GetAudit(ctx, "missing"); err == nil || !strings.Contains(err.Error(), "API 404") {
		t.Fatalf("expected API 404 on missing audit ID, got %v", err)
	}

	replayRes, err := client.ReplayAudit(ctx, "ctl-ex-1", controlplane.AuditReplayInput{
		ReplayedBy:         "ctl-qa",
		OverrideHeaders:    map[string]string{"X-Valid": "true"},
		OverrideBodyBase64: base64.StdEncoding.EncodeToString([]byte(`{"replayed":true}`)),
	})
	if err != nil {
		t.Fatalf("ReplayAudit() error = %v", err)
	}
	if replayRes.Status != store.AuditStatusOK {
		t.Fatalf("expected OK replay result, got %+v", replayRes)
	}

	// DLQ roundtrips via ctl.Client.
	for i, valid := range []string{"true", "false", "false"} {
		if err := brk.PublishDLQ(ctx, broker.DLQSubject("orders", "ingest"), nats.Header{
			"X-Siroq-Mediation":      []string{"orders"},
			"X-Siroq-Route-Id":       []string{"ingest"},
			"X-Siroq-Exchange-Id":    []string{"ctl-dlq-" + string(rune('a'+i))},
			"X-Siroq-Correlation-Id": []string{"ctl-dlq-corr"},
			"X-Valid":                []string{valid},
		}, []byte(`{"idx":1}`)); err != nil {
			t.Fatalf("PublishDLQ() error = %v", err)
		}
	}

	dlqList, err := client.ListDLQ(ctx, "", 10)
	if err != nil {
		t.Fatalf("ListDLQ() error = %v", err)
	}
	if len(dlqList) != 3 {
		t.Fatalf("expected 3 DLQ messages, got %d", len(dlqList))
	}

	first, err := client.GetDLQ(ctx, dlqList[0].Sequence)
	if err != nil {
		t.Fatalf("GetDLQ() error = %v", err)
	}
	if first.Sequence != dlqList[0].Sequence {
		t.Fatalf("GetDLQ sequence mismatch: %d != %d", first.Sequence, dlqList[0].Sequence)
	}

	batchRes, err := client.ReplayDLQBatch(ctx, replay.DLQBatchReplayRequest{
		MediationName: "orders",
		RouteID:       "ingest",
		ReplayedBy:    "ctl-batch",
		Limit:         10,
	})
	if err != nil {
		t.Fatalf("ReplayDLQBatch() error = %v", err)
	}
	if batchRes.Attempted != 3 || batchRes.Succeeded != 1 || batchRes.Failed != 2 {
		t.Fatalf("unexpected ReplayDLQBatch result: %+v", batchRes)
	}

	remaining, err := client.ListDLQ(ctx, "", 10)
	if err != nil || len(remaining) != 2 {
		t.Fatalf("expected 2 remaining DLQ messages, got %+v (err=%v)", remaining, err)
	}

	dlqRes, err := client.ReplayDLQ(ctx, remaining[0].Sequence, controlplane.DLQReplayInput{
		ReplayedBy:      "ctl-single",
		OverrideHeaders: map[string]string{"X-Valid": "true"},
	})
	if err != nil {
		t.Fatalf("ReplayDLQ() error = %v", err)
	}
	if dlqRes.Status != store.AuditStatusOK {
		t.Fatalf("expected OK ReplayDLQ, got %+v", dlqRes)
	}

	if err := client.DeleteDLQ(ctx, remaining[1].Sequence); err != nil {
		t.Fatalf("DeleteDLQ() error = %v", err)
	}
	if err := client.DeleteDLQ(ctx, remaining[1].Sequence); err == nil || !strings.Contains(err.Error(), "API 404") {
		t.Fatalf("expected API 404 on deleting already-deleted seq, got %v", err)
	}

	if err := brk.PublishDLQ(ctx, broker.DLQSubject("orders", "ingest"), nil, []byte("to-purge")); err != nil {
		t.Fatal(err)
	}
	if err := client.PurgeDLQ(ctx, "siroq.dlq.orders.ingest"); err != nil {
		t.Fatalf("PurgeDLQ() error = %v", err)
	}
	afterPurge, err := client.ListDLQ(ctx, "", 10)
	if err != nil || len(afterPurge) != 0 {
		t.Fatalf("expected empty DLQ after PurgeDLQ, got %+v (err=%v)", afterPurge, err)
	}
}
