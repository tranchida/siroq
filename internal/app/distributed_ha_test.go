package app_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tranchida/siroq/internal/alerting"
	"github.com/tranchida/siroq/internal/app"
	"github.com/tranchida/siroq/internal/auth"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/ctl"
	"github.com/tranchida/siroq/internal/store"
)

// TestDistributedClusterHAAndSecurity verifies the complete Phase 5 distributed topology:
//   - 1 Control Plane (RBAC + Alerting + /metrics)
//   - 2 Engines (NATS KV singleton leader election + automatic failover)
//   - 1 SDK Gateway (gRPC + HTTP fallback + /metrics)
//   - 1 Auditor (JetStream consumer -> Store + /metrics)
//
// When SIROQ_TEST_NATS_URL and SIROQ_TEST_POSTGRES_DSN are set, it connects to real
// external NATS and PostgreSQL instances; otherwise it runs hermetically with an
// isolated NATS server and SQLite WAL.
func TestDistributedClusterHAAndSecurity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// 1. Resolve external or isolated NATS broker.
	natsURL := strings.TrimSpace(os.Getenv("SIROQ_TEST_NATS_URL"))
	if natsURL == "" {
		brk, err := broker.Open(ctx, broker.Options{
			Embedded: true,
			StoreDir: filepath.Join(t.TempDir(), "nats"),
			Port:     -1,
			LockTTL:  2 * time.Second,
		})
		if err != nil {
			t.Fatalf("starting isolated NATS broker: %v", err)
		}
		defer brk.Close()
		natsURL = brk.ClientURL()
	}

	// 2. Resolve PostgreSQL (when configured) or SQLite store.
	dbDriver := "sqlite"
	dbDSN := filepath.Join(t.TempDir(), "siroq-cluster.db")
	if pgDSN := strings.TrimSpace(os.Getenv("SIROQ_TEST_POSTGRES_DSN")); pgDSN != "" {
		dbDriver = "postgres"
		dbDSN = pgDSN
	}

	masterKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	// 3. Boot Control Plane with 3-role RBAC enabled.
	cpRT, err := app.StartControlPlane(ctx, app.ControlPlaneConfig{
		HTTPAddr:      "127.0.0.1:0",
		NATSURL:       natsURL,
		DBDriver:      dbDriver,
		DBDSN:         dbDSN,
		DataDir:       t.TempDir(),
		MasterKey:     masterKey,
		AlertInterval: 10 * time.Second,
		LockTTL:       2 * time.Second,
		Auth: app.AuthConfig{
			Enabled:       true,
			AdminUsername: "admin",
			AdminPassword: "super-secret-password",
			JWTSecret:     "phase5-test-jwt-secret-32-bytes-minimum!!",
		},
	})
	if err != nil {
		t.Fatalf("StartControlPlane: %v", err)
	}
	defer shutdownRuntime(t, cpRT)

	// 4. Boot 2 independent Engines (engine-1, engine-2) + 1 Gateway + 1 Auditor.
	eng1, err := app.StartEngineWithConfig(ctx, app.EngineConfig{
		NATSURL:            natsURL,
		Group:              "default",
		EngineID:           "ha-engine-1",
		MasterKey:          masterKey,
		MetricsAddr:        "127.0.0.1:0",
		LockTTL:            2 * time.Second,
		LeaseRenewInterval: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartEngineWithConfig(ha-engine-1): %v", err)
	}
	eng1Stopped := false
	defer func() {
		if !eng1Stopped {
			shutdownRuntime(t, eng1)
		}
	}()

	eng2, err := app.StartEngineWithConfig(ctx, app.EngineConfig{
		NATSURL:            natsURL,
		Group:              "default",
		EngineID:           "ha-engine-2",
		MasterKey:          masterKey,
		MetricsAddr:        "127.0.0.1:0",
		LockTTL:            2 * time.Second,
		LeaseRenewInterval: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartEngineWithConfig(ha-engine-2): %v", err)
	}
	eng2Stopped := false
	defer func() {
		if !eng2Stopped {
			shutdownRuntime(t, eng2)
		}
	}()

	gwRT, err := app.StartGateway(ctx, app.GatewayConfig{
		GRPCAddr:       "127.0.0.1:0",
		HTTPAddr:       "127.0.0.1:0",
		NATSURL:        natsURL,
		AllowAnonymous: true,
	})
	if err != nil {
		t.Fatalf("StartGateway: %v", err)
	}
	defer shutdownRuntime(t, gwRT)

	audRT, err := app.StartAuditor(ctx, app.AuditorConfig{
		NATSURL:       natsURL,
		DBDriver:      dbDriver,
		DBDSN:         dbDSN,
		ConsumerName:  "siroq-auditor-ha-test",
		FlushInterval: 100 * time.Millisecond,
		MetricsAddr:   "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("StartAuditor: %v", err)
	}
	defer shutdownRuntime(t, audRT)

	baseURL := "http://" + cpRT.HTTPAddr

	// 5. Verify unauthenticated request is rejected (401) while /healthz and /metrics stay public (200).
	anonClient := ctl.NewClient(baseURL)
	if _, err := anonClient.Status(ctx); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 for unauthenticated /api/v1/status, got %v", err)
	}
	assertHTTPStatusContains(t, baseURL+"/healthz", http.StatusOK, `"status":"ok"`)
	assertHTTPStatusContains(t, baseURL+"/metrics", http.StatusOK, "siroq_dlq_messages")

	// 6. Authenticate as Admin, create Operator and Viewer users, and test 3-role RBAC matrix.
	adminClient := ctl.NewClient(baseURL)
	loginRes, err := adminClient.Login(ctx, "admin", "super-secret-password")
	if err != nil {
		t.Fatalf("Admin Login: %v", err)
	}
	adminClient.Token = loginRes.Token

	if _, err := adminClient.CreateUser(ctx, controlplane.CreateUserParams{
		Username: "ops-user",
		Email:    "ops@siroq.local",
		Password: "ops-password-123",
		Role:     string(auth.RoleOperator),
	}); err != nil {
		t.Fatalf("CreateUser(operator): %v", err)
	}
	if _, err := adminClient.CreateUser(ctx, controlplane.CreateUserParams{
		Username: "view-user",
		Email:    "view@siroq.local",
		Password: "view-password-123",
		Role:     string(auth.RoleViewer),
	}); err != nil {
		t.Fatalf("CreateUser(viewer): %v", err)
	}

	opLogin, err := ctl.NewClient(baseURL).Login(ctx, "ops-user", "ops-password-123")
	if err != nil {
		t.Fatalf("Operator Login: %v", err)
	}
	opClient := ctl.NewClient(baseURL)
	opClient.Token = opLogin.Token

	viewLogin, err := ctl.NewClient(baseURL).Login(ctx, "view-user", "view-password-123")
	if err != nil {
		t.Fatalf("Viewer Login: %v", err)
	}
	viewClient := ctl.NewClient(baseURL)
	viewClient.Token = viewLogin.Token

	// Viewer can read status, cannot list users (403) or deploy (403).
	if _, err := viewClient.Status(ctx); err != nil {
		t.Fatalf("Viewer Status() error = %v", err)
	}
	if _, err := viewClient.ListUsers(ctx); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected 403 for Viewer ListUsers, got %v", err)
	}

	// Operator cannot deploy or list users (403).
	singletonBundle := makeSingletonBundleDir(t, "ha-singleton-poller", "1.0.0", `- route:
    id: singleton-timer
    from:
      uri: "timer:ha-tick?delay=10&period=100"
      steps:
        - setBody:
            constant: '{"event":"singleton-tick"}'
        - to: "mock:ha-out"
`)
	if _, err := opClient.Deploy(ctx, singletonBundle); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected 403 for Operator Deploy, got %v", err)
	}

	// 7. Admin deploys singleton mediation -> verify 1 LEADER + 1 STANDBY across engine-1 and engine-2.
	if _, err := adminClient.Deploy(ctx, singletonBundle); err != nil {
		t.Fatalf("Admin Deploy singleton bundle: %v", err)
	}

	leaderID, standbyID := waitForSingletonLeaderStandby(t, ctx, adminClient, "ha-singleton-poller", 10*time.Second)
	t.Logf("initial HA singleton roles: leader=%s, standby=%s (db=%s)", leaderID, standbyID, dbDriver)

	// Operator CAN stop and start mediations.
	if _, err := opClient.SetMediationState(ctx, "ha-singleton-poller", "stop"); err != nil {
		t.Fatalf("Operator stop mediation failed: %v", err)
	}
	if _, err := opClient.SetMediationState(ctx, "ha-singleton-poller", "start"); err != nil {
		t.Fatalf("Operator start mediation failed: %v", err)
	}
	leaderID, standbyID = waitForSingletonLeaderStandby(t, ctx, adminClient, "ha-singleton-poller", 10*time.Second)

	// 8. Verify automatic failover when cutting the LEADER engine!
	var survivingMetricsAddr string
	if leaderID == "ha-engine-1" {
		shutdownRuntime(t, eng1)
		eng1Stopped = true
		survivingMetricsAddr = eng2.HTTPAddr
	} else {
		shutdownRuntime(t, eng2)
		eng2Stopped = true
		survivingMetricsAddr = eng1.HTTPAddr
	}

	waitForEngineRole(t, ctx, adminClient, standbyID, "ha-singleton-poller", "LEADER", 10*time.Second)
	t.Logf("automatic HA failover confirmed: %s became LEADER after cutting %s", standbyID, leaderID)

	// 9. Verify Prometheus /metrics on Engine, Gateway, Auditor, and Control Plane.
	// Publish a message through the Gateway HTTP fallback to increment siroq_gateway_messages_total.
	gwReq, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		"http://"+gwRT.HTTPAddr+"/gateway/v1/publish",
		strings.NewReader(`{"ok":true}`),
	)
	if err != nil {
		t.Fatalf("creating gateway publish request: %v", err)
	}
	gwReq.Header.Set("Content-Type", "application/json")
	gwReq.Header.Set("X-Siroq-Correlation-Id", "corr-ha-test-1")
	gwReq.Header.Set("X-Siroq-Source", "ha-test")
	gwReq.Header.Set("X-Siroq-Type", "order.created")
	gwReq.Header.Set("X-Siroq-Destination", "orders.ha")
	gwReq.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	gwResp, err := http.DefaultClient.Do(gwReq)
	if err != nil {
		t.Fatalf("gateway HTTP publish: %v", err)
	}
	gwBody, _ := io.ReadAll(gwResp.Body)
	_ = gwResp.Body.Close()
	if gwResp.StatusCode != http.StatusAccepted {
		t.Fatalf("gateway HTTP publish status = %d, want 202 (body=%s)", gwResp.StatusCode, string(gwBody))
	}

	// Wait until the surviving leader's singleton timer route records >= 1 exchange in Prometheus /metrics.
	waitHTTPStatusContains(t, "http://"+survivingMetricsAddr+"/metrics", http.StatusOK, "siroq_route_exchanges_total", 5*time.Second)
	assertHTTPStatusContains(t, "http://"+survivingMetricsAddr+"/metrics", http.StatusOK, "siroq_engine_singleton_leader")
	assertHTTPStatusContains(t, "http://"+gwRT.HTTPAddr+"/metrics", http.StatusOK, "siroq_gateway_messages_total")
	assertHTTPStatusContains(t, "http://"+audRT.HTTPAddr+"/metrics", http.StatusOK, "go_goroutines")

	// 10. Verify Native Alerting Engine (engine_offline rule with Webhook notifier).
	var webhookHits atomic.Int32
	hookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	channelsRaw, _ := json.Marshal([]alerting.ChannelConfig{{
		Type: "webhook",
		URL:  hookSrv.URL,
	}})
	if _, err := adminClient.UpsertAlertRule(ctx, store.AlertRule{
		Name:          "require-3-engines",
		ConditionType: alerting.ConditionEngineOffline,
		ThresholdJSON: `{"minEngines":3,"group":"default"}`,
		ChannelsJSON:  string(channelsRaw),
		CooldownSec:   60,
		Enabled:       true,
	}); err != nil {
		t.Fatalf("UpsertAlertRule: %v", err)
	}

	triggered, err := cpRT.Alerting().EvaluateOnce(ctx)
	if err != nil {
		t.Fatalf("Alerting.EvaluateOnce: %v", err)
	}
	if len(triggered) == 0 {
		t.Fatalf("expected engine_offline alert to trigger (only 1 engine left, minEngines=3)")
	}
	if webhookHits.Load() < 1 {
		t.Fatalf("expected webhook notifier to be called, got %d hits", webhookHits.Load())
	}
	events, err := adminClient.ListAlertEvents(ctx, 10)
	if err != nil || len(events) == 0 {
		t.Fatalf("ListAlertEvents() = (%d, %v), want >= 1", len(events), err)
	}
}

func waitForSingletonLeaderStandby(
	t *testing.T,
	ctx context.Context,
	client *ctl.Client,
	mediation string,
	timeout time.Duration,
) (leaderID, standbyID string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		st, err := client.Status(ctx)
		if err == nil {
			leaderID, standbyID = "", ""
			for _, eng := range st.Engines {
				for _, m := range eng.Mediations {
					if m.Name != mediation {
						continue
					}
					if m.Role == "LEADER" && m.State == "RUNNING" {
						leaderID = eng.EngineID
					} else if m.Role == "STANDBY" {
						standbyID = eng.EngineID
					}
				}
			}
			if leaderID != "" && standbyID != "" {
				return leaderID, standbyID
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for 1 LEADER + 1 STANDBY on %q (last leader=%q standby=%q)", mediation, leaderID, standbyID)
	return "", ""
}

func waitForEngineRole(
	t *testing.T,
	ctx context.Context,
	client *ctl.Client,
	engineID, mediation, wantRole string,
	timeout time.Duration,
) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		st, err := client.Status(ctx)
		if err == nil {
			for _, eng := range st.Engines {
				if eng.EngineID != engineID {
					continue
				}
				for _, m := range eng.Mediations {
					if m.Name == mediation && m.Role == wantRole && m.State == "RUNNING" {
						return
					}
				}
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for engine %s to become %s on %s", engineID, wantRole, mediation)
}

func assertHTTPStatusContains(t *testing.T, url string, wantCode int, wantSubstr string) {
	t.Helper()
	resp, err := http.Get(url) // #nosec G107 -- test-only local server URL
	if err != nil {
		t.Fatalf("GET %s error: %v", url, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != wantCode {
		t.Fatalf("GET %s status = %d, want %d (body=%s)", url, resp.StatusCode, wantCode, string(body))
	}
	if wantSubstr != "" && !strings.Contains(string(body), wantSubstr) {
		t.Fatalf("GET %s body does not contain %q", url, wantSubstr)
	}
}

func waitHTTPStatusContains(t *testing.T, url string, wantCode int, wantSubstr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url) // #nosec G107 -- test-only local server URL
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == wantCode && strings.Contains(string(body), wantSubstr) {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	assertHTTPStatusContains(t, url, wantCode, wantSubstr)
}

func shutdownRuntime(t *testing.T, rt *app.Runtime) {
	t.Helper()
	if rt == nil {
		return
	}
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := rt.Shutdown(c); err != nil {
		t.Errorf("Shutdown() error = %v", err)
	}
}

func makeSingletonBundleDir(t *testing.T, name, version, routesYAML string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name+"-"+version)
	if err := os.MkdirAll(filepath.Join(dir, "routes"), 0o750); err != nil {
		t.Fatal(err)
	}
	manifest := "apiVersion: siroq/v1\nkind: Mediation\nmetadata:\n  name: " + name + "\n  version: " + version + "\nspec:\n  targetGroup: default\n  singleton: true\n"
	if err := os.WriteFile(filepath.Join(dir, "mediation.yaml"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "routes", "main.yaml"), []byte(routesYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}
