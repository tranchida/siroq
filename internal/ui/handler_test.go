package ui_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/engine"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/sqlite"
	"github.com/tranchida/siroq/internal/ui"
)

func TestWebConsoleEndToEndWorkflow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir := t.TempDir()
	brk, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: filepath.Join(dir, "nats"),
		Port:     -1,
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	defer brk.Close()

	st, err := sqlite.Open(ctx, filepath.Join(dir, "siroq.db"))
	if err != nil {
		t.Fatalf("sqlite.Open() error = %v", err)
	}
	defer func() { _ = st.Close() }()

	seal, err := crypto.NewSealFromString("phase3-console-test-master-key")
	if err != nil {
		t.Fatalf("NewSealFromString() error = %v", err)
	}

	cpSvc, err := controlplane.NewService(controlplane.Config{
		Store:  st,
		Broker: brk,
		Seal:   seal,
	})
	if err != nil {
		t.Fatalf("controlplane.NewService() error = %v", err)
	}

	aud, err := audit.NewAuditor(audit.AuditorConfig{
		Store:         st,
		Broker:        brk,
		BatchSize:     10,
		FlushInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("audit.NewAuditor() error = %v", err)
	}
	if err := aud.Start(ctx); err != nil {
		t.Fatalf("aud.Start() error = %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = aud.Stop(stopCtx)
	}()

	eng, err := engine.New(engine.Options{
		EngineID:          "ui-e2e-engine",
		Group:             "default",
		Version:           "0.3.0-test",
		WorkBaseDir:       filepath.Join(dir, "work"),
		Broker:            brk,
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

	uiHandler := ui.NewHandler(cpSvc, brk, "0.3.0-test", nil)
	ts := httptest.NewServer(uiHandler)
	defer ts.Close()

	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	// 1. Verify root redirect and all embedded static assets (zero CDN, zero Node.js).
	resp, err := client.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET / error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != "/ui/" {
		t.Fatalf("GET / = %d loc=%q, want 302 /ui/", resp.StatusCode, resp.Header.Get("Location"))
	}

	for _, asset := range []string{
		"/static/css/app.css",
		"/static/css/theme.css",
		"/static/vendor/htmx.min.js",
		"/static/vendor/htmx-ext-sse.js",
		"/static/vendor/alpine.min.js",
		"/static/vendor/panzoom.min.js",
		"/static/vendor/codemirror-yaml.min.js",
		"/static/js/console.js",
	} {
		r, err := client.Get(ts.URL + asset)
		if err != nil {
			t.Fatalf("GET %s error = %v", asset, err)
		}
		body, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if r.StatusCode != http.StatusOK || len(body) == 0 {
			t.Fatalf("GET %s = %d len=%d, want 200 non-empty", asset, r.StatusCode, len(body))
		}
	}

	// 2. Verify Dashboard SSR & real-time SSE stream.
	dashBody := mustGetHTML(t, client, ts.URL+"/ui/")
	if !strings.Contains(dashBody, `sse-connect="/ui/events/stream"`) {
		t.Fatalf("dashboard missing SSE connect attribute")
	}

	sseCtx, sseCancel := context.WithTimeout(ctx, 5*time.Second)
	defer sseCancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/ui/events/stream", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("GET /ui/events/stream error = %v", err)
	}
	if !strings.HasPrefix(sseResp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("SSE content-type = %q, want text/event-stream", sseResp.Header.Get("Content-Type"))
	}
	scanner := bufio.NewScanner(sseResp.Body)
	var sseLines []string
	for scanner.Scan() {
		line := scanner.Text()
		sseLines = append(sseLines, line)
		if strings.HasPrefix(line, "event: sse-heartbeat") {
			break
		}
	}
	_ = sseResp.Body.Close()
	sseDump := strings.Join(sseLines, "\n")
	for _, wantEvt := range []string{"event: dashboard-kpis", "event: dashboard-engines", "event: dashboard-streams", "event: dashboard-audit"} {
		if !strings.Contains(sseDump, wantEvt) {
			t.Fatalf("SSE stream missing %q; got:\n%s", wantEvt, sseDump)
		}
	}

	// 3. Configure a property and an encrypted secret via the Config UI; confirm secret never leaks.
	cfgForm := url.Values{
		"scope":       {"global"},
		"key":         {"erp.token"},
		"value":       {"ultra-secret-ui-token"},
		"is_secret":   {"1"},
		"description": {"ERP secret"},
	}
	cfgHTML := mustPostFormHTML(t, client, ts.URL+"/ui/config", cfgForm)
	if strings.Contains(cfgHTML, "ultra-secret-ui-token") {
		t.Fatalf("cleartext secret leaked in Config UI HTML!")
	}
	if !strings.Contains(cfgHTML, "erp.token") {
		t.Fatalf("expected erp.token in config table")
	}

	// 4. Dry-run validate and hot-deploy a mediation purely from the Console Web YAML form.
	manifestV1 := `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: orders-ui
  version: 1.0.0
  description: "Déployé depuis la console Web"
spec:
  targetGroup: default
  audit:
    level: FULL
    maskHeaders: ["Authorization"]
    maskJsonPaths: ["$.customer.iban"]
  requiredSecrets:
    - erp.token
`
	routeV1 := fmt.Sprintf(`- route:
    id: orders-process
    from:
      uri: "nats:siroq.msg.orders.ui?url=%s&jetstream=true&stream=SIROQ_MSG&durable=orders_ui_c1&maxDeliver=1&dlqSubject=siroq.dlq.orders-ui.orders-process&dlqStream=SIROQ_DLQ"
      steps:
        - setHeader:
            name: "X-Internal-Secret"
            constant: "{{secret:erp.token}}"
        - validate:
            simple: "${body} contains 'OK'"
        - setBody:
            constant: '{"status":"accepted"}'
        - to: "mock:orders-ok"
`, brk.ClientURL())

	valHTML := mustPostFormHTML(t, client, ts.URL+"/ui/mediations/validate", url.Values{
		"manifest_yaml":  {manifestV1},
		"route_filename": {"routes/main.yaml"},
		"route_yaml":     {routeV1},
	})
	if !strings.Contains(valHTML, "Bundle valide") {
		t.Fatalf("expected valid bundle feedback, got:\n%s", valHTML)
	}

	deployHTML := mustPostFormHTML(t, client, ts.URL+"/ui/mediations/deploy", url.Values{
		"manifest_yaml":  {manifestV1},
		"route_filename": {"routes/main.yaml"},
		"route_yaml":     {routeV1},
	})
	if !strings.Contains(deployHTML, "Déploiement réussi") {
		t.Fatalf("expected deploy success feedback, got:\n%s", deployHTML)
	}

	waitForEngineMediation(t, eng, "orders-ui", "1.0.0")

	// 5. Inspect mediation list auto-refresh partial & detail page (SVG route graph + live engines + node inspector).
	tableHTML := mustGetHTML(t, client, ts.URL+"/ui/mediations/table")
	if !strings.Contains(tableHTML, "orders-ui") || !strings.Contains(tableHTML, `id="mediations-count" hx-swap-oob="true"`) {
		t.Fatalf("mediations table partial missing mediation row or OOB count: %s", tableHTML)
	}
	detailHTML := mustGetHTML(t, client, ts.URL+"/ui/mediations/orders-ui")
	if !strings.Contains(detailHTML, "<svg ") || !strings.Contains(detailHTML, "orders-process") {
		t.Fatalf("mediation detail page missing SVG route graph")
	}
	medEnginesHTML := mustGetHTML(t, client, ts.URL+"/ui/mediations/orders-ui/engines")
	if !strings.Contains(medEnginesHTML, "ui-e2e-engine") || !strings.Contains(medEnginesHTML, "RUNNING") {
		t.Fatalf("mediation live engines partial missing engine state: %s", medEnginesHTML)
	}
	nodeHTML := mustGetHTML(t, client, ts.URL+"/ui/mediations/orders-ui/node?route=orders-process&node=from-0")
	if !strings.Contains(nodeHTML, "orders-process") || !strings.Contains(nodeHTML, "siroq.msg.orders.ui") {
		t.Fatalf("node inspector missing route details: %s", nodeHTML)
	}

	// 6. Publish a failing message with PII -> lands in SIROQ_DLQ + audited with masked PII & MessageHistory.
	msg := &nats.Msg{
		Subject: "siroq.msg.orders.ui",
		Data:    []byte(`{"state":"FAIL","customer":{"iban":"FR76999900001111"}}`),
		Header: nats.Header{
			"Authorization":          []string{"Bearer super-secret-jwt"},
			"X-Siroq-Correlation-Id": []string{"corr-ui-phase3-001"},
		},
	}
	if _, err := brk.JetStream().PublishMsg(ctx, msg); err != nil {
		t.Fatalf("PublishMsg() error = %v", err)
	}

	// Wait until the failed exchange is persisted by Auditor.
	var failedEx *store.AuditExchange
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		page, err := cpSvc.QueryAudit(ctx, store.AuditFilter{CorrelationID: "corr-ui-phase3-001", Limit: 10})
		if err == nil && len(page.Exchanges) > 0 {
			failedEx = &page.Exchanges[0]
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	if failedEx == nil {
		t.Fatal("timed out waiting for failed exchange in audit store")
	}

	// 7. Inspect Audit Explorer & Detail Drawer via UI HTML; verify PII + secrets are masked!
	auditHTML := mustGetHTML(t, client, ts.URL+"/ui/audit?mediation=orders-ui")
	if !strings.Contains(auditHTML, "corr-ui-phase3-001") && !strings.Contains(auditHTML, failedEx.ID[:12]) {
		t.Fatalf("audit explorer missing failed exchange")
	}
	exDetailHTML := mustGetHTML(t, client, ts.URL+"/ui/audit/"+url.PathEscape(failedEx.ID))
	if strings.Contains(exDetailHTML, "FR76999900001111") || strings.Contains(exDetailHTML, "super-secret-jwt") || strings.Contains(exDetailHTML, "ultra-secret-ui-token") {
		t.Fatalf("PII or secret leaked in Audit Detail UI!")
	}
	if !strings.Contains(exDetailHTML, "[REDACTED]") || !strings.Contains(exDetailHTML, "MessageHistory") {
		t.Fatalf("expected [REDACTED] and MessageHistory in Audit Detail UI")
	}

	// 8. Replay from the Web Console Audit Drawer with a fixed payload!
	replayHTML := mustPostFormHTML(t, client, ts.URL+"/ui/audit/"+url.PathEscape(failedEx.ID)+"/replay", url.Values{
		"use_override_body": {"1"},
		"override_body":     {`{"state":"OK","customer":{"iban":"FR7600000000"}}`},
		"reason":            {"Corrigé depuis la console Web"},
	})
	if !strings.Contains(replayHTML, "Rejeu réussi") {
		t.Fatalf("expected successful replay feedback, got:\n%s", replayHTML)
	}

	// Verify replayed child exchange persisted and original marked REPLAYED.
	deadline = time.Now().Add(6 * time.Second)
	var replayedOK bool
	for time.Now().Before(deadline) {
		children, err := cpSvc.QueryAudit(ctx, store.AuditFilter{ParentExchangeID: failedEx.ID, Limit: 5})
		if err == nil && len(children.Exchanges) > 0 && children.Exchanges[0].Status == store.AuditStatusOK {
			orig, err := cpSvc.GetAudit(ctx, failedEx.ID)
			if err == nil && orig.Status == store.AuditStatusReplayed {
				replayedOK = true
				break
			}
		}
		time.Sleep(80 * time.Millisecond)
	}
	if !replayedOK {
		t.Fatal("timed out waiting for replayed OK child exchange and REPLAYED original status")
	}

	// 9. Inspect Queues & DLQ page, auto-refresh partial, and Engines Fleet page.
	dlqHTML := mustGetHTML(t, client, ts.URL+"/ui/dlq")
	if !strings.Contains(dlqHTML, "SIROQ_DLQ") || !strings.Contains(dlqHTML, "orders-ui") {
		t.Fatalf("DLQ page missing SIROQ_DLQ message")
	}
	streamsTableHTML := mustGetHTML(t, client, ts.URL+"/ui/streams/table?stream=SIROQ_DLQ")
	if !strings.Contains(streamsTableHTML, "orders-ui") || !strings.Contains(streamsTableHTML, `id="dlq-streams-summary" hx-swap-oob="innerHTML"`) {
		t.Fatalf("streams table partial missing DLQ row or OOB summary strip: %s", streamsTableHTML)
	}

	// 10. Copy and Move a DLQ message to SIROQ_MSG via the Web Console endpoints.
	dlqMsgs, err := cpSvc.ListDLQ(ctx, "", 10)
	if err != nil || len(dlqMsgs) == 0 {
		t.Fatalf("ListDLQ() = (%d, %v), want >= 1", len(dlqMsgs), err)
	}
	dlqSeq := dlqMsgs[0].Sequence
	drawerHTML := mustGetHTML(t, client, fmt.Sprintf("%s/ui/streams/SIROQ_DLQ/%d", ts.URL, dlqSeq))
	if !strings.Contains(drawerHTML, "Copier ou déplacer vers une autre queue") {
		t.Fatalf("stream detail drawer missing transfer form")
	}
	copyHTML := mustPostFormHTML(t, client, fmt.Sprintf("%s/ui/streams/SIROQ_DLQ/%d/copy", ts.URL, dlqSeq), url.Values{
		"target_subject": {"siroq.msg.orders.copied"},
		"reason":         {"ui copy test"},
	})
	if !strings.Contains(copyHTML, "Copié avec succès") {
		t.Fatalf("copy response missing success banner: %s", copyHTML)
	}
	moveHTML := mustPostFormHTML(t, client, fmt.Sprintf("%s/ui/streams/SIROQ_DLQ/%d/move", ts.URL, dlqSeq), url.Values{
		"target_subject": {"siroq.msg.orders.moved"},
		"reason":         {"ui move test"},
	})
	if !strings.Contains(moveHTML, "Déplacé avec succès") {
		t.Fatalf("move response missing success banner: %s", moveHTML)
	}
	if _, err := cpSvc.GetStreamMessage(ctx, broker.StreamDLQ, dlqSeq); !errors.Is(err, broker.ErrNotFound) {
		t.Fatalf("expected moved DLQ message #%d to be deleted, got err=%v", dlqSeq, err)
	}
	copiedList, err := cpSvc.ListStreamMessages(ctx, broker.StreamMessages, "siroq.msg.orders.copied", 10)
	if err != nil || len(copiedList) != 1 {
		t.Fatalf("expected 1 copied message on siroq.msg.orders.copied, got (%d, %v)", len(copiedList), err)
	}
	movedList, err := cpSvc.ListStreamMessages(ctx, broker.StreamMessages, "siroq.msg.orders.moved", 10)
	if err != nil || len(movedList) != 1 {
		t.Fatalf("expected 1 moved message on siroq.msg.orders.moved, got (%d, %v)", len(movedList), err)
	}

	enginesHTML := mustGetHTML(t, client, ts.URL+"/ui/engines")
	if !strings.Contains(enginesHTML, "ui-e2e-engine") {
		t.Fatalf("Engines page missing ui-e2e-engine")
	}
}

func mustGetHTML(t *testing.T, client *http.Client, target string) string {
	t.Helper()
	resp, err := client.Get(target)
	if err != nil {
		t.Fatalf("GET %s error = %v", target, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading %s body: %v", target, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d; body=%s", target, resp.StatusCode, string(body))
	}
	return string(body)
}

func mustPostFormHTML(t *testing.T, client *http.Client, target string, data url.Values) string {
	t.Helper()
	resp, err := client.PostForm(target, data)
	if err != nil {
		t.Fatalf("POST %s error = %v", target, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading %s body: %v", target, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s status = %d; body=%s", target, resp.StatusCode, string(body))
	}
	return string(body)
}

func waitForEngineMediation(t *testing.T, eng *engine.Engine, name, version string) {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		for _, m := range eng.Status().Mediations {
			if m.Name == name && m.Version == version && m.State == "RUNNING" {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for engine mediation %s@%s RUNNING", name, version)
}
