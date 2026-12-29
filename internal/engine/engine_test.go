package engine

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tranchida/gocamel"
	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/store"
)

func buildTestBundle(t *testing.T, name, version, routeYAML string, requiredSecret string) *bundle.Bundle {
	t.Helper()

	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "routes"), 0o750); err != nil {
		t.Fatal(err)
	}

	secBlock := ""
	if requiredSecret != "" {
		secBlock = "  requiredSecrets:\n    - " + requiredSecret + "\n"
	}

	manifest := "apiVersion: siroq/v1\nkind: Mediation\nmetadata:\n  name: " + name +
		"\n  version: " + version + "\nspec:\n  targetGroup: default\n" + secBlock

	if err := os.WriteFile(filepath.Join(dir, "mediation.yaml"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "routes", "main.yaml"), []byte(routeYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	b, err := bundle.PackDirectory(dir)
	if err != nil {
		t.Fatalf("PackDirectory() error = %v", err)
	}
	return b
}

func TestEngineHotReloadAndRollback(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	b, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	defer b.Close()

	seal, err := crypto.NewSealFromString("test-master-key-for-siroq")
	if err != nil {
		t.Fatal(err)
	}

	// Publish an encrypted secret into NATS KV.
	encToken, err := seal.Encrypt("secret-token-v1", "global:demo.token")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.PutConfigRecord(ctx, broker.ConfigRecord{
		Scope:     "global",
		Key:       "demo.token",
		ValueEnc:  encToken,
		IsSecret:  true,
		UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	eng, err := New(Options{
		EngineID:          "eng-test-1",
		Group:             "default",
		WorkBaseDir:       t.TempDir(),
		Broker:            b,
		Seal:              seal,
		HeartbeatInterval: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("engine.New() error = %v", err)
	}
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("engine.Start() error = %v", err)
	}
	defer eng.Stop()

	// Deploy v1.0.0 using a timer route referencing the encrypted secret.
	v1Route := `- route:
    id: tick-v1
    from:
      uri: "timer:v1?period=200&repeatCount=2"
      steps:
        - setHeader:
            name: "X-Token"
            constant: "{{secret:demo.token}}"
        - to: "mock:out-v1"
`
	b1 := buildTestBundle(t, "demo", "1.0.0", v1Route, "demo.token")
	if err := b.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: "demo",
		TargetGroup:   "default",
		Version:       "1.0.0",
		DesiredState:  "DEPLOYED",
		Checksum:      b1.Checksum,
		Archive:       b1.Archive,
		UpdatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	waitForMediation(t, eng, "demo", "1.0.0", "RUNNING")

	// Deploy v2.0.0 hot-reload.
	v2Route := `- route:
    id: tick-v2
    from:
      uri: "timer:v2?period=200&repeatCount=2"
      steps:
        - setBody:
            constant: "hello-v2"
        - to: "mock:out-v2"
`
	b2 := buildTestBundle(t, "demo", "2.0.0", v2Route, "")
	if err := b.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: "demo",
		TargetGroup:   "default",
		Version:       "2.0.0",
		DesiredState:  "DEPLOYED",
		Checksum:      b2.Checksum,
		Archive:       b2.Archive,
		UpdatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	waitForMediation(t, eng, "demo", "2.0.0", "RUNNING")

	// Deploy invalid v3.0.0 (uses disabled exec: component) -> v2.0.0 must keep running!
	v3Bad := `- route:
    id: bad-v3
    from:
      uri: "timer:v3?period=1000"
      steps:
        - to: "exec:echo"
`
	b3 := buildTestBundle(t, "demo", "3.0.0", v3Bad, "")
	if err := b.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: "demo",
		TargetGroup:   "default",
		Version:       "3.0.0",
		DesiredState:  "DEPLOYED",
		Checksum:      b3.Checksum,
		Archive:       b3.Archive,
		UpdatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	time.Sleep(300 * time.Millisecond)
	st := eng.Status()
	if len(st.Mediations) != 1 || st.Mediations[0].Version != "2.0.0" || st.Mediations[0].State != "RUNNING" {
		t.Fatalf("expected v2.0.0 to remain RUNNING after rejected v3.0.0, got %+v", st.Mediations)
	}
	if st.Mediations[0].LastError == "" {
		t.Fatal("expected LastError to record rejected v3.0.0")
	}

	// Rollback explicitly to v1.0.0.
	if err := b.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: "demo",
		TargetGroup:   "default",
		Version:       "1.0.0",
		DesiredState:  "DEPLOYED",
		Checksum:      b1.Checksum,
		Archive:       b1.Archive,
		UpdatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	waitForMediation(t, eng, "demo", "1.0.0", "RUNNING")
}

func waitForMediation(t *testing.T, eng *Engine, name, version, state string) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, m := range eng.Status().Mediations {
			if m.Name == name && m.Version == version && m.State == state {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s@%s=%s; current status: %+v", name, version, state, eng.Status().Mediations)
}

func TestResolvePlaceholdersReturnsUniqueSecrets(t *testing.T) {
	t.Parallel()

	seal, err := crypto.NewSealFromString("test-master-key-for-siroq")
	if err != nil {
		t.Fatal(err)
	}
	encA, err := seal.Encrypt("secret-alpha-1234", "global:key.a")
	if err != nil {
		t.Fatal(err)
	}
	encB, err := seal.Encrypt("secret-beta-5678", "orders:key.b")
	if err != nil {
		t.Fatal(err)
	}

	cache := newConfigCache()
	cache.Set(broker.ConfigRecord{Scope: "global", Key: "prop.host", ValueEnc: "api.example.com", IsSecret: false})
	cache.Set(broker.ConfigRecord{Scope: "global", Key: "key.a", ValueEnc: encA, IsSecret: true})
	cache.Set(broker.ConfigRecord{Scope: "orders", Key: "key.b", ValueEnc: encB, IsSecret: true})

	raw := []byte("url: https://{{prop:prop.host}}/v1?a={{secret:key.a}}&b={{secret:key.b}}&a2={{secret:key.a}}&dir={{bundle.dir}}")
	resolved, secrets, err := resolvePlaceholders("orders", "/tmp/work-1", raw, cache, seal)
	if err != nil {
		t.Fatalf("resolvePlaceholders() error = %v", err)
	}

	wantResolved := "url: https://api.example.com/v1?a=secret-alpha-1234&b=secret-beta-5678&a2=secret-alpha-1234&dir=/tmp/work-1"
	if string(resolved) != wantResolved {
		t.Fatalf("resolved = %q, want %q", resolved, wantResolved)
	}
	if len(secrets) != 2 || secrets[0] != "secret-alpha-1234" || secrets[1] != "secret-beta-5678" {
		t.Fatalf("secrets = %#v, want deduplicated [secret-alpha-1234, secret-beta-5678]", secrets)
	}

	// Default value on missing prop works, overridden when present, and forbidden on secrets.
	withDefaults := []byte("timeout: {{prop:missing.timeout:5m}} host: {{prop:prop.host:fallback.local}}")
	resDef, _, err := resolvePlaceholders("orders", "/tmp/work-1", withDefaults, cache, seal)
	if err != nil {
		t.Fatalf("resolvePlaceholders(withDefaults) error = %v", err)
	}
	if string(resDef) != "timeout: 5m host: api.example.com" {
		t.Fatalf("resDef = %q, want %q", string(resDef), "timeout: 5m host: api.example.com")
	}
	if _, _, err := resolvePlaceholders("orders", "/tmp/work-1", []byte("tok: {{secret:key.a:bad}}"), cache, seal); err == nil {
		t.Fatal("expected inline default on secret placeholder to fail")
	}
}

func TestBuildBundleContextAuditHistoryAndSecretFreeFromURI(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	brk, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	defer brk.Close()

	seal, err := crypto.NewSealFromString("test-master-key-for-siroq")
	if err != nil {
		t.Fatal(err)
	}
	encToken, err := seal.Encrypt("super-secret-from-uri-token", "global:nats.token")
	if err != nil {
		t.Fatal(err)
	}

	cache := newConfigCache()
	cache.Set(broker.ConfigRecord{Scope: "global", Key: "nats.token", ValueEnc: encToken, IsSecret: true})

	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "routes"), 0o750); err != nil {
		t.Fatal(err)
	}
	manifest := `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: orders
  version: 1.2.0
spec:
  targetGroup: default
  requiredSecrets:
    - nats.token
  audit:
    level: FULL
    maskHeaders:
      - X-Partner-Key
    maskJsonPaths:
      - $.customer.iban
`
	routeYAML := `- route:
    id: ingest-orders
    from:
      uri: "nats:siroq.msg.orders.test?token={{secret:nats.token}}"
      steps:
        - setHeader:
            name: "X-Leak"
            constant: "token={{secret:nats.token}}"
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

	// Verify ValidateBundle succeeds without audit publisher and nats-js component is registered.
	routeIDs, err := ValidateBundle(b, cache, seal, ComponentPolicy{})
	if err != nil {
		t.Fatalf("ValidateBundle() error = %v", err)
	}
	if len(routeIDs) != 1 || routeIDs[0] != "ingest-orders" {
		t.Fatalf("ValidateBundle() routeIDs = %v, want [ingest-orders]", routeIDs)
	}

	pub := audit.NewPublisher(brk, audit.ModeStrictAck, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer func() { _ = pub.Close(context.Background()) }()

	camelCtx, _, masker, _, err := buildBundleContext(
		b,
		t.TempDir(),
		cache,
		seal,
		ComponentPolicy{},
		"eng-audit-1",
		brk,
		pub,
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("buildBundleContext() error = %v", err)
	}
	if masker == nil {
		t.Fatal("expected non-nil masker")
	}
	if _, err := camelCtx.GetComponent("nats-js"); err != nil {
		t.Fatalf("expected nats-js component to be registered: %v", err)
	}

	r := camelCtx.GetRoute("ingest-orders")
	if r == nil {
		t.Fatal("expected route ingest-orders")
	}

	ex := gocamel.NewExchange(ctx)
	ex.In.SetHeader("X-Partner-Key", "partner-secret")
	ex.In.SetHeader("X-Valid", "false")
	ex.In.SetBody([]byte(`{"customer":{"iban":"FR7630006000011234567890189"}}`))

	if err := r.Process(ex); err == nil {
		t.Fatal("expected validation failure")
	}

	events := readAuditEventsFromBroker(t, brk)
	if len(events) != 1 {
		t.Fatalf("expected 1 audit event, got %d", len(events))
	}
	evt := events[0]
	if evt.Status != store.AuditStatusDLQ {
		t.Fatalf("Status = %q, want DLQ", evt.Status)
	}
	if strings.Contains(evt.FromURI, "super-secret-from-uri-token") {
		t.Fatalf("FromURI leaked decrypted secret: %q", evt.FromURI)
	}
	if !strings.Contains(evt.FromURI, "{{secret:nats.token}}") && !strings.Contains(evt.FromURI, "[REDACTED]") {
		t.Fatalf("expected secret-free FromURI, got %q", evt.FromURI)
	}
	if evt.HeadersIn["X-Partner-Key"] != audit.RedactedValue {
		t.Fatalf("expected X-Partner-Key masked, got %+v", evt.HeadersIn)
	}
	if evt.HeadersOut["X-Leak"] != "token=[REDACTED]" {
		t.Fatalf("expected X-Leak scrubbed, got %+v", evt.HeadersOut)
	}
	if strings.Contains(string(evt.BodyInInline), "FR7630006000011234567890189") || !strings.Contains(string(evt.BodyInInline), audit.RedactedValue) {
		t.Fatalf("expected BodyInInline JSONPath masked, got %s", evt.BodyInInline)
	}
	if len(evt.Steps) < 2 {
		t.Fatalf("expected MessageHistory steps recorded, got %+v", evt.Steps)
	}
	if evt.Steps[len(evt.Steps)-1].Status != store.AuditStatusError {
		t.Fatalf("expected last step ERROR, got %+v", evt.Steps)
	}
}

func TestEngineHandleReplayRPC(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	brk, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	defer brk.Close()

	seal, err := crypto.NewSealFromString("test-master-key-for-siroq")
	if err != nil {
		t.Fatal(err)
	}
	encSec, err := seal.Encrypt("backend-key-xyz", "orders:backend.key")
	if err != nil {
		t.Fatal(err)
	}
	if err := brk.PutConfigRecord(ctx, broker.ConfigRecord{
		Scope:     "orders",
		Key:       "backend.key",
		ValueEnc:  encSec,
		IsSecret:  true,
		UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	eng, err := New(Options{
		EngineID:          "eng-replay-1",
		Group:             "default",
		WorkBaseDir:       t.TempDir(),
		Broker:            brk,
		Seal:              seal,
		AuditMode:         audit.ModeStrictAck,
		HeartbeatInterval: 200 * time.Millisecond,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer eng.Stop()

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
    - backend.key
  audit:
    level: ON_ERROR
    maskJsonPaths:
      - $.secretField
`
	routeYAML := `- route:
    id: process-order
    from:
      uri: "nats:siroq.msg.orders.rpc"
      steps:
        - setHeader:
            name: "X-Key-Echo"
            constant: "{{secret:backend.key}}"
        - validate:
            simple: "${header.X-Valid} == 'true'"
        - to: "mock:out"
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
	waitForMediation(t, eng, "orders", "1.0.0", "RUNNING")

	// 1. Missing mediation returns ERROR result.
	missingRes, err := brk.RequestReplay(ctx, "default", broker.ReplayCommand{
		MediationName: "unknown",
		RouteID:       "r1",
	})
	if err != nil {
		t.Fatalf("RequestReplay(missing) error = %v", err)
	}
	if missingRes.Status != "ERROR" {
		t.Fatalf("expected ERROR for missing mediation, got %+v", missingRes)
	}

	// 2. Missing route returns ERROR result.
	noRouteRes, err := brk.RequestEngineReplay(ctx, "eng-replay-1", broker.ReplayCommand{
		MediationName: "orders",
		RouteID:       "missing-route",
	})
	if err != nil {
		t.Fatalf("RequestEngineReplay(missing route) error = %v", err)
	}
	if noRouteRes.Status != "ERROR" {
		t.Fatalf("expected ERROR for missing route, got %+v", noRouteRes)
	}

	// 3. Failing replay returns ERROR, emits audit ERROR (no DLQ re-insertion).
	failRes, err := brk.RequestReplay(ctx, "default", broker.ReplayCommand{
		MediationName:    "orders",
		RouteID:          "process-order",
		CorrelationID:    "corr-fail-1",
		ParentExchangeID: "orig-ex-1",
		ReplayedBy:       "bob",
		Headers:          map[string]string{"X-Valid": "false"},
		Body:             []byte(`{"secretField":"abc"}`),
	})
	if err != nil {
		t.Fatalf("RequestReplay(fail) error = %v", err)
	}
	if failRes.Status != "ERROR" || failRes.ExchangeID == "" || failRes.EngineID != "eng-replay-1" {
		t.Fatalf("unexpected failRes: %+v", failRes)
	}

	// 4. Successful replay via BodyRef and RequestEngineReplay -> OK and audited even under ON_ERROR.
	if err := brk.PutPayload(ctx, "orig-ex-1.in", []byte(`{"secretField":"top-secret-iban","orderId":"ORD-42"}`)); err != nil {
		t.Fatal(err)
	}
	okRes, err := brk.RequestEngineReplay(ctx, "eng-replay-1", broker.ReplayCommand{
		MediationName:    "orders",
		RouteID:          "process-order",
		CorrelationID:    "corr-ok-1",
		ParentExchangeID: "orig-ex-1",
		ReplayedBy:       "alice",
		Headers:          map[string]string{"X-Valid": "true"},
		BodyRef:          "orig-ex-1.in",
	})
	if err != nil {
		t.Fatalf("RequestEngineReplay(ok) error = %v", err)
	}
	if okRes.Status != "OK" || okRes.ExchangeID == "" || okRes.CorrelationID != "corr-ok-1" {
		t.Fatalf("unexpected okRes: %+v", okRes)
	}

	dlqMsgs, err := brk.ListDLQMessages(ctx, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dlqMsgs) != 0 {
		t.Fatalf("expected 0 DLQ messages for replay executions, got %d", len(dlqMsgs))
	}

	events := readAuditEventsFromBroker(t, brk)
	if len(events) != 2 {
		t.Fatalf("expected 2 audit events (failed replay + ok replay), got %d", len(events))
	}
	if events[0].Status != store.AuditStatusError || events[0].ParentExchangeID != "orig-ex-1" {
		t.Fatalf("unexpected event 0: %+v", events[0])
	}
	if events[1].ID != okRes.ExchangeID || events[1].Status != store.AuditStatusOK ||
		events[1].ParentExchangeID != "orig-ex-1" || events[1].ReplayedBy != "alice" {
		t.Fatalf("unexpected event 1: %+v", events[1])
	}
	if strings.Contains(string(events[1].BodyInInline), "top-secret-iban") || !strings.Contains(string(events[1].BodyInInline), audit.RedactedValue) {
		t.Fatalf("expected BodyInInline masked on replay audit event, got %s", events[1].BodyInInline)
	}
	if len(events[1].Steps) == 0 {
		t.Fatal("expected MessageHistory steps on replay audit event")
	}
}

func readAuditEventsFromBroker(t *testing.T, brk *broker.Broker) []audit.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := brk.JetStream().Stream(ctx, broker.StreamAudit)
	if err != nil {
		t.Fatalf("Stream(%s) error = %v", broker.StreamAudit, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("Stream.Info() error = %v", err)
	}
	if info.State.Msgs == 0 || info.State.LastSeq == 0 {
		return nil
	}
	var out []audit.Event
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		raw, err := stream.GetMsg(ctx, seq)
		if err != nil {
			continue
		}
		var evt audit.Event
		if err := json.Unmarshal(raw.Data, &evt); err != nil {
			t.Fatalf("unmarshal audit event seq %d: %v", seq, err)
		}
		out = append(out, evt)
	}
	return out
}
