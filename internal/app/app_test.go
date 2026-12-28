package app_test

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/tranchida/siroq/internal/app"
	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/ctl"
	"github.com/tranchida/siroq/internal/store"
)

func TestAllInOneDeployHotReloadAndRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	start := time.Now()
	rt, err := app.StartAllInOne(ctx, app.AllInOneConfig{
		HTTPAddr: "127.0.0.1:0",
		DataDir:  t.TempDir(),
		NATSPort: -1,
		Group:    "default",
		EngineID: "e2e-engine-1",
	})
	if err != nil {
		t.Fatalf("StartAllInOne() error = %v", err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutCancel()
		if err := rt.Shutdown(shutCtx); err != nil {
			t.Errorf("Shutdown() error = %v", err)
		}
	}()

	bootDuration := time.Since(start)
	t.Logf("siroq all-in-one booted in %v (http=%s, nats=%s)", bootDuration, rt.HTTPAddr, rt.NATSURL)

	client := ctl.NewClient("http://" + rt.HTTPAddr)

	// 1. Set a property and an encrypted secret; verify secret is masked on read.
	if _, err := client.SetConfig(ctx, "global", "greeting.target", "Siroq", false, "greeting target"); err != nil {
		t.Fatalf("SetConfig property error = %v", err)
	}
	secView, err := client.SetConfig(ctx, "global", "erp.token", "top-secret-42", true, "ERP API token")
	if err != nil {
		t.Fatalf("SetConfig secret error = %v", err)
	}
	if secView.Value != "********" {
		t.Fatalf("expected masked secret value, got %q", secView.Value)
	}

	// 2. Deploy v1.0.0 from a bundle directory.
	bundleV1 := makeBundleDir(t, "orders-e2e", "1.0.0", `- route:
    id: orders-v1
    from:
      uri: "timer:orders1?period=500&repeatCount=2"
      steps:
        - setBody:
            constant: "hello {{prop:greeting.target}}"
        - setHeader:
            name: "X-Auth"
            constant: "{{secret:erp.token}}"
        - to: "mock:orders-v1"
`)
	res1, err := client.Deploy(ctx, bundleV1)
	if err != nil {
		t.Fatalf("Deploy v1 error = %v", err)
	}
	if res1.Version.Version != "1.0.0" {
		t.Fatalf("deployed version = %q, want 1.0.0", res1.Version.Version)
	}
	if err := client.WaitUntilRunning(ctx, "orders-e2e", "1.0.0", 5*time.Second); err != nil {
		t.Fatalf("WaitUntilRunning v1 error = %v", err)
	}

	// 3. Hot-reload to v1.1.0 without restarting Siroq.
	bundleV2 := makeBundleDir(t, "orders-e2e", "1.1.0", `- route:
    id: orders-v2
    from:
      uri: "timer:orders2?period=500&repeatCount=2"
      steps:
        - setBody:
            constant: "updated {{prop:greeting.target}}"
        - to: "mock:orders-v2"
`)
	res2, err := client.Deploy(ctx, bundleV2)
	if err != nil {
		t.Fatalf("Deploy v2 error = %v", err)
	}
	if res2.Version.Version != "1.1.0" {
		t.Fatalf("deployed version = %q, want 1.1.0", res2.Version.Version)
	}
	if err := client.WaitUntilRunning(ctx, "orders-e2e", "1.1.0", 5*time.Second); err != nil {
		t.Fatalf("WaitUntilRunning v2 error = %v", err)
	}

	// 4. Stop and restart mediation.
	if _, err := client.SetMediationState(ctx, "orders-e2e", "stop"); err != nil {
		t.Fatalf("stop mediation error = %v", err)
	}
	if _, err := client.SetMediationState(ctx, "orders-e2e", "start"); err != nil {
		t.Fatalf("start mediation error = %v", err)
	}
	if err := client.WaitUntilRunning(ctx, "orders-e2e", "1.1.0", 5*time.Second); err != nil {
		t.Fatalf("WaitUntilRunning after restart error = %v", err)
	}

	// 5. Roll back to v1.0.0 and verify hot-reload back to v1.0.0.
	rb, err := client.Rollback(ctx, "orders-e2e", "1.0.0")
	if err != nil {
		t.Fatalf("Rollback error = %v", err)
	}
	if rb.Mediation.ActiveVersion != "1.0.0" {
		t.Fatalf("active version after rollback = %q, want 1.0.0", rb.Mediation.ActiveVersion)
	}
	if err := client.WaitUntilRunning(ctx, "orders-e2e", "1.0.0", 5*time.Second); err != nil {
		t.Fatalf("WaitUntilRunning after rollback error = %v", err)
	}

	// 6. Verify version history has both versions.
	versions, err := client.ListVersions(ctx, "orders-e2e")
	if err != nil {
		t.Fatalf("ListVersions error = %v", err)
	}
	if len(versions) != 2 {
		t.Fatalf("expected 2 versions, got %d", len(versions))
	}
}

func TestAllInOneAuditDLQAndReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rt, err := app.StartAllInOne(ctx, app.AllInOneConfig{
		HTTPAddr:  "127.0.0.1:0",
		DataDir:   t.TempDir(),
		NATSPort:  -1,
		Group:     "default",
		EngineID:  "e2e-audit-engine-1",
		AuditMode: audit.ModeStrictAck,
	})
	if err != nil {
		t.Fatalf("StartAllInOne() error = %v", err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutCancel()
		if err := rt.Shutdown(shutCtx); err != nil {
			t.Errorf("Shutdown() error = %v", err)
		}
	}()

	client := ctl.NewClient("http://" + rt.HTTPAddr)

	// 1. Configure encrypted secret referenced by the bundle.
	if _, err := client.SetConfig(ctx, "orders-audit", "api.key", "super-secret-token-value", true, "orders API key"); err != nil {
		t.Fatalf("SetConfig secret error = %v", err)
	}

	// 2. Deploy bundle with ON_ERROR audit, header/JSONPath masking, and validate step.
	bundleDir := makeAuditBundleDir(t, "orders-audit", "1.0.0", `- route:
    id: ingest-order
    from:
      uri: "nats:siroq.msg.orders.in"
      steps:
        - setHeader:
            name: "X-Used-Key"
            constant: "{{secret:api.key}}"
        - validate:
            simple: "${header.X-Valid} == 'true'"
        - to: "mock:done"
`)
	if _, err := client.Deploy(ctx, bundleDir); err != nil {
		t.Fatalf("Deploy() error = %v", err)
	}
	if err := client.WaitUntilRunning(ctx, "orders-audit", "1.0.0", 5*time.Second); err != nil {
		t.Fatalf("WaitUntilRunning() error = %v", err)
	}
	// Give NATS subscriber inside gocamel a brief moment to attach.
	time.Sleep(150 * time.Millisecond)

	// 3. Publish failing message over NATS with sensitive headers & JSON IBAN.
	nc, err := nats.Connect(rt.NATSURL)
	if err != nil {
		t.Fatalf("nats.Connect() error = %v", err)
	}
	defer nc.Close()

	rawBody := `{"customer":{"iban":"FR7630006000011234567890189","name":"Alice"}}`
	if err := nc.PublishMsg(&nats.Msg{
		Subject: "siroq.msg.orders.in",
		Header: nats.Header{
			"Authorization":     []string{"Bearer top-secret"},
			"X-Internal-Secret": []string{"my-secret"},
			"X-Valid":           []string{"false"},
		},
		Data: []byte(rawBody),
	}); err != nil {
		t.Fatalf("PublishMsg() error = %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("nc.Flush() error = %v", err)
	}

	// 4. Assert SIROQ_DLQ receives the unmasked message via /api/v1/dlq.
	waitForAudit(t, 6*time.Second, func() bool {
		msgs, err := client.ListDLQ(ctx, "", 10)
		return err == nil && len(msgs) == 1
	})

	msgs, err := client.ListDLQ(ctx, "", 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("ListDLQ() = %+v, err=%v", msgs, err)
	}
	dlqEntry, err := client.GetDLQ(ctx, msgs[0].Sequence)
	if err != nil {
		t.Fatalf("GetDLQ() error = %v", err)
	}
	if string(dlqEntry.Body) != rawBody {
		t.Fatalf("expected unmasked DLQ body %s, got %s", rawBody, string(dlqEntry.Body))
	}

	// 5. Assert /api/v1/audit contains DLQ exchange with Steps and masked PII.
	var origID string
	waitForAudit(t, 6*time.Second, func() bool {
		page, err := client.QueryAudit(ctx, store.AuditFilter{
			MediationName: "orders-audit",
			Status:        store.AuditStatusDLQ,
		})
		if err != nil || len(page.Exchanges) == 0 {
			return false
		}
		origID = page.Exchanges[0].ID
		return true
	})

	origEx, err := client.GetAudit(ctx, origID)
	if err != nil {
		t.Fatalf("GetAudit() error = %v", err)
	}
	if origEx.Status != store.AuditStatusDLQ {
		t.Fatalf("expected status DLQ, got %q", origEx.Status)
	}
	if len(origEx.Steps) == 0 {
		t.Fatal("expected Steps populated on audited exchange")
	}
	if origEx.HeadersIn["Authorization"] != audit.RedactedValue {
		t.Fatalf("expected Authorization masked, got %q", origEx.HeadersIn["Authorization"])
	}
	if origEx.HeadersIn["X-Internal-Secret"] != audit.RedactedValue {
		t.Fatalf("expected X-Internal-Secret masked, got %q", origEx.HeadersIn["X-Internal-Secret"])
	}
	if strings.Contains(string(origEx.BodyInInline), "FR7630006000011234567890189") ||
		!strings.Contains(string(origEx.BodyInInline), audit.RedactedValue) {
		t.Fatalf("expected IBAN masked in audit body, got %s", string(origEx.BodyInInline))
	}

	payloadBytes, contentType, err := client.GetAuditPayload(ctx, origID, "in")
	if err != nil {
		t.Fatalf("GetAuditPayload() error = %v", err)
	}
	if !strings.HasPrefix(contentType, "application/json") {
		t.Fatalf("expected application/json content-type, got %q", contentType)
	}
	if strings.Contains(string(payloadBytes), "FR7630006000011234567890189") {
		t.Fatalf("expected masked payload from /payload endpoint, got %s", string(payloadBytes))
	}

	// 6. Replay from DLQ with X-Valid: true override.
	replayRes, err := client.ReplayDLQ(ctx, dlqEntry.Sequence, controlplane.DLQReplayInput{
		ReplayedBy:      "ops-e2e",
		Reason:          "corrected X-Valid header",
		OverrideHeaders: map[string]string{"X-Valid": "true"},
	})
	if err != nil {
		t.Fatalf("ReplayDLQ() error = %v", err)
	}
	if replayRes.Status != store.AuditStatusOK {
		t.Fatalf("expected replay status OK, got %+v", replayRes)
	}

	// 7. Assert child OK audit exchange with ParentExchangeID == origID, original REPLAYED, and DLQ deleted.
	var childEx *store.AuditExchange
	waitForAudit(t, 6*time.Second, func() bool {
		got, err := client.GetAudit(ctx, replayRes.ExchangeID)
		if err != nil {
			return false
		}
		childEx = got
		return true
	})
	if childEx.Status != store.AuditStatusOK {
		t.Fatalf("expected child audit status OK, got %q", childEx.Status)
	}
	if childEx.ParentExchangeID != origID {
		t.Fatalf("expected child ParentExchangeID=%q, got %q", origID, childEx.ParentExchangeID)
	}

	updatedOrig, err := client.GetAudit(ctx, origID)
	if err != nil {
		t.Fatalf("GetAudit(orig) error = %v", err)
	}
	if updatedOrig.Status != store.AuditStatusReplayed {
		t.Fatalf("expected original status REPLAYED, got %q", updatedOrig.Status)
	}

	if _, err := client.GetDLQ(ctx, dlqEntry.Sequence); err == nil {
		t.Fatalf("expected DLQ entry %d to be deleted after OK replay", dlqEntry.Sequence)
	}
	remainingDLQ, err := client.ListDLQ(ctx, "", 10)
	if err != nil {
		t.Fatalf("ListDLQ() after replay error = %v", err)
	}
	if len(remainingDLQ) != 0 {
		t.Fatalf("expected 0 remaining DLQ messages, got %d", len(remainingDLQ))
	}
}

func waitForAudit(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("condition not satisfied within %s", timeout)
}

func makeAuditBundleDir(t *testing.T, name, version, routeYAML string) string {
	t.Helper()

	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "routes"), 0o750); err != nil {
		t.Fatal(err)
	}
	manifest := `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: ` + name + `
  version: ` + version + `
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

	if err := os.WriteFile(filepath.Join(dir, "mediation.yaml"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "routes", "main.yaml"), []byte(routeYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func makeBundleDir(t *testing.T, name, version, routeYAML string) string {
	t.Helper()

	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "routes"), 0o750); err != nil {
		t.Fatal(err)
	}
	manifest := `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: ` + name + `
  version: ` + version + `
spec:
  targetGroup: default
  requiredProperties:
    - greeting.target
  requiredSecrets:
    - erp.token
`
	if err := os.WriteFile(filepath.Join(dir, "mediation.yaml"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "routes", "main.yaml"), []byte(routeYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestAllInOneWebConsoleAndAPI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rt, err := app.StartAllInOne(ctx, app.AllInOneConfig{
		HTTPAddr: "127.0.0.1:0",
		DataDir:  t.TempDir(),
		NATSPort: -1,
		Group:    "default",
		EngineID: "console-e2e-engine",
	})
	if err != nil {
		t.Fatalf("StartAllInOne() error = %v", err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutCancel()
		if err := rt.Shutdown(shutCtx); err != nil {
			t.Errorf("Shutdown() error = %v", err)
		}
	}()

	baseURL := "http://" + rt.HTTPAddr
	for _, path := range []string{
		"/healthz",
		"/api/v1/status",
		"/ui/",
		"/ui/mediations",
		"/ui/audit",
		"/ui/dlq",
		"/ui/engines",
		"/ui/config",
		"/static/css/app.css",
		"/static/vendor/htmx.min.js",
		"/static/vendor/codemirror-yaml.min.js",
		"/static/vendor/panzoom.min.js",
	} {
		resp, err := http.Get(baseURL + path) // #nosec G107 -- local ephemeral test server
		if err != nil {
			t.Fatalf("GET %s error = %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || len(body) == 0 {
			t.Fatalf("GET %s = %d (len=%d), want 200 non-empty", path, resp.StatusCode, len(body))
		}
	}

	// Open an active SSE stream and verify Shutdown terminates it promptly without hanging.
	sseResp, err := http.Get(baseURL + "/ui/events/stream") // #nosec G107 -- local ephemeral test server
	if err != nil {
		t.Fatalf("GET /ui/events/stream error = %v", err)
	}
	defer sseResp.Body.Close()
	buf := make([]byte, 64)
	if _, err := sseResp.Body.Read(buf); err != nil {
		t.Fatalf("reading initial SSE chunk: %v", err)
	}
}
