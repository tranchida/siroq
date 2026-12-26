package controlplane_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/engine"
	"github.com/tranchida/siroq/internal/replay"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/sqlite"
)

type httpTestEnv struct {
	ctx context.Context
	brk *broker.Broker
	st  *sqlite.Store
	svc *controlplane.Service
	srv *httptest.Server
}

func newHTTPTestEnv(t *testing.T) *httpTestEnv {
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

	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "cp-http-test.db"))
	if err != nil {
		t.Fatalf("sqlite.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	seal, err := crypto.NewSealFromString("controlplane-http-test-key")
	if err != nil {
		t.Fatalf("NewSealFromString() error = %v", err)
	}

	eng, err := engine.New(engine.Options{
		EngineID:          "cp-http-eng-1",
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
      uri: "nats:siroq.msg.orders.http.test"
      steps:
        - validate:
            simple: "${header.X-Valid} == 'true'"
        - setBody:
            constant: '{"processed":true}'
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
		t.Fatal("engine did not report orders@1.0.0 RUNNING in time")
	}

	handler := controlplane.NewHTTPHandler(svc, "0.2.0-test", logger)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	return &httpTestEnv{
		ctx: ctx,
		brk: brk,
		st:  st,
		svc: svc,
		srv: srv,
	}
}

func doHTTPRequest(t *testing.T, method, url string, body io.Reader, contentType string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatalf("NewRequest(%s %s) error = %v", method, url, err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP %s %s error = %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll(%s %s) error = %v", method, url, err)
	}
	return resp, raw
}

func TestHTTPAuditEndpoints(t *testing.T) {
	t.Parallel()
	env := newHTTPTestEnv(t)

	now := time.Now().UTC().Truncate(time.Millisecond)
	if err := env.brk.PutPayload(env.ctx, "ex-claim.in", []byte(`{"big":true}`)); err != nil {
		t.Fatalf("PutPayload(in) error = %v", err)
	}
	if err := env.brk.PutPayload(env.ctx, "ex-claim.out", []byte("plain-out-text")); err != nil {
		t.Fatalf("PutPayload(out) error = %v", err)
	}

	err := env.st.InsertAuditBatch(env.ctx, []store.AuditExchange{
		{
			ID:               "ex-inline",
			CorrelationID:    "corr-1",
			MediationName:    "orders",
			MediationVersion: "1.0.0",
			RouteID:          "ingest",
			EngineID:         "cp-http-eng-1",
			SourceApp:        "checkout",
			MessageType:      "OrderCreated",
			Status:           store.AuditStatusDLQ,
			StartedAt:        now.Add(-2 * time.Second),
			DurationMs:       12,
			FromURI:          "nats:siroq.msg.orders.http.test",
			HeadersIn:        map[string]string{"X-Tenant": "acme", "X-Valid": "true"},
			HeadersOut:       map[string]string{"Content-Type": "application/octet-stream"},
			BodyInInline:     []byte(`{"id":1}`),
			BodyInSize:       8,
			BodyOutInline:    []byte{0x00, 0x01, 0x02},
			BodyOutSize:      3,
			Steps: []store.AuditStep{
				{ID: "step-1", StepIndex: 0, ProcessorID: "validate1", Status: store.AuditStatusOK, DurationMs: 5},
			},
		},
		{
			ID:               "ex-claim",
			CorrelationID:    "corr-2",
			ParentExchangeID: "ex-inline",
			MediationName:    "orders",
			MediationVersion: "1.0.0",
			RouteID:          "ingest",
			EngineID:         "cp-http-eng-1",
			Status:           store.AuditStatusError,
			StartedAt:        now.Add(-1 * time.Second),
			DurationMs:       7,
			FromURI:          "nats:siroq.msg.orders.http.test",
			ErrorMessage:     "boom",
			HeadersIn:        map[string]string{"X-Tenant": "beta"},
			BodyInRef:        "ex-claim.in",
			BodyInSize:       12,
			BodyOutRef:       "ex-claim.out",
			BodyOutSize:      14,
		},
	})
	if err != nil {
		t.Fatalf("InsertAuditBatch() error = %v", err)
	}

	// Query audit with filters.
	resp, raw := doHTTPRequest(t, http.MethodGet,
		env.srv.URL+"/api/v1/audit?mediation=orders&status=DLQ&header_key=X-Tenant&header_value=acme&limit=10&offset=0",
		nil, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/audit status = %d, body=%s", resp.StatusCode, raw)
	}
	var page store.AuditPage
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatalf("Unmarshal(AuditPage) error = %v", err)
	}
	if page.Total != 1 || len(page.Exchanges) != 1 || page.Exchanges[0].ID != "ex-inline" {
		t.Fatalf("unexpected audit query page: %+v", page)
	}

	// Invalid query parameters -> 400.
	for _, tc := range []struct {
		name  string
		query string
	}{
		{"invalid from", "from=not-a-time"},
		{"invalid to", "to=not-a-time"},
		{"invalid limit", "limit=-5"},
		{"invalid offset", "offset=abc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, b := doHTTPRequest(t, http.MethodGet, env.srv.URL+"/api/v1/audit?"+tc.query, nil, "")
			if r.StatusCode != http.StatusBadRequest {
				t.Fatalf("%s: status = %d, want 400, body=%s", tc.name, r.StatusCode, b)
			}
		})
	}

	// Get audit by ID + 404 on unknown ID.
	resp, raw = doHTTPRequest(t, http.MethodGet, env.srv.URL+"/api/v1/audit/ex-inline", nil, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/audit/ex-inline status = %d, body=%s", resp.StatusCode, raw)
	}
	var gotEx store.AuditExchange
	if err := json.Unmarshal(raw, &gotEx); err != nil {
		t.Fatal(err)
	}
	if gotEx.ID != "ex-inline" || len(gotEx.Steps) != 1 || gotEx.Steps[0].ProcessorID != "validate1" {
		t.Fatalf("unexpected GetAudit response: %+v", gotEx)
	}

	resp, _ = doHTTPRequest(t, http.MethodGet, env.srv.URL+"/api/v1/audit/unknown-id", nil, "")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /api/v1/audit/unknown-id status = %d, want 404", resp.StatusCode)
	}

	// Payload endpoint (default side=in, explicit side=in/out, inline + Claim-Check, 400, 404).
	payloadCases := []struct {
		name     string
		path     string
		wantCode int
		wantCT   string
		wantBody []byte
	}{
		{"inline default in", "/api/v1/audit/ex-inline/payload", http.StatusOK, "application/json", []byte(`{"id":1}`)},
		{"inline binary out", "/api/v1/audit/ex-inline/payload?side=out", http.StatusOK, "application/octet-stream", []byte{0x00, 0x01, 0x02}},
		{"claim-check json in", "/api/v1/audit/ex-claim/payload?side=in", http.StatusOK, "application/json", []byte(`{"big":true}`)},
		{"claim-check text out", "/api/v1/audit/ex-claim/payload?side=out", http.StatusOK, "application/octet-stream", []byte("plain-out-text")},
		{"invalid side", "/api/v1/audit/ex-inline/payload?side=both", http.StatusBadRequest, "", nil},
		{"unknown exchange", "/api/v1/audit/does-not-exist/payload?side=in", http.StatusNotFound, "", nil},
	}
	for _, tc := range payloadCases {
		t.Run(tc.name, func(t *testing.T) {
			r, b := doHTTPRequest(t, http.MethodGet, env.srv.URL+tc.path, nil, "")
			if r.StatusCode != tc.wantCode {
				t.Fatalf("%s: status = %d, want %d, body=%s", tc.name, r.StatusCode, tc.wantCode, b)
			}
			if tc.wantCode == http.StatusOK {
				if ct := r.Header.Get("Content-Type"); ct != tc.wantCT {
					t.Fatalf("%s: Content-Type = %q, want %q", tc.name, ct, tc.wantCT)
				}
				if sz := r.Header.Get("X-Siroq-Payload-Size"); sz != strconv.Itoa(len(tc.wantBody)) {
					t.Fatalf("%s: X-Siroq-Payload-Size = %q, want %d", tc.name, sz, len(tc.wantBody))
				}
				if !bytes.Equal(b, tc.wantBody) {
					t.Fatalf("%s: body = %q, want %q", tc.name, b, tc.wantBody)
				}
			}
		})
	}

	// Replay audit endpoint: empty POST body, base64 override, invalid base64 (400), unknown field (400), unknown ID (404).
	resp, raw = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/audit/ex-inline/replay", http.NoBody, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("empty POST /api/v1/audit/ex-inline/replay status = %d, body=%s", resp.StatusCode, raw)
	}
	var replayRes broker.ReplayResult
	if err := json.Unmarshal(raw, &replayRes); err != nil {
		t.Fatal(err)
	}
	if replayRes.Status != store.AuditStatusOK {
		t.Fatalf("expected OK replay result, got %+v", replayRes)
	}

	b64 := base64.StdEncoding.EncodeToString([]byte(`{"override":true}`))
	resp, raw = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/audit/ex-inline/replay",
		strings.NewReader(`{"replayedBy":"qa","overrideBodyBase64":"`+b64+`"}`), "application/json")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("base64 POST replay status = %d, body=%s", resp.StatusCode, raw)
	}

	resp, _ = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/audit/ex-inline/replay",
		strings.NewReader(`{"overrideBodyBase64":"!!!invalid-base64"}`), "application/json")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid base64 replay status = %d, want 400", resp.StatusCode)
	}

	resp, _ = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/audit/ex-inline/replay",
		strings.NewReader(`{"unknownField":123}`), "application/json")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown field replay status = %d, want 400", resp.StatusCode)
	}

	resp, _ = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/audit/missing-id/replay", http.NoBody, "")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown ID replay status = %d, want 404", resp.StatusCode)
	}
}

func TestHTTPDLQEndpoints(t *testing.T) {
	t.Parallel()
	env := newHTTPTestEnv(t)

	publishDLQ := func(exID, valid string, body []byte) {
		t.Helper()
		if err := env.brk.PublishDLQ(env.ctx, broker.DLQSubject("orders", "ingest"), nats.Header{
			"X-Siroq-Mediation":      []string{"orders"},
			"X-Siroq-Route-Id":       []string{"ingest"},
			"X-Siroq-Exchange-Id":    []string{exID},
			"X-Siroq-Correlation-Id": []string{"corr-" + exID},
			"X-Valid":                []string{valid},
			"X-DLQ-Error":            []string{"validation failed"},
		}, body); err != nil {
			t.Fatalf("PublishDLQ(%s) error = %v", exID, err)
		}
	}

	publishDLQ("dlq-1", "false", []byte(`{"item":1}`))
	publishDLQ("dlq-2", "true", []byte(`{"item":2}`))

	// List DLQ + invalid limit.
	resp, raw := doHTTPRequest(t, http.MethodGet, env.srv.URL+"/api/v1/dlq?subject=siroq.dlq.orders.*&limit=10", nil, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/dlq status = %d, body=%s", resp.StatusCode, raw)
	}
	var listResp struct {
		Messages []broker.DLQMessage `json:"messages"`
	}
	if err := json.Unmarshal(raw, &listResp); err != nil {
		t.Fatal(err)
	}
	if len(listResp.Messages) != 2 {
		t.Fatalf("expected 2 DLQ messages, got %d", len(listResp.Messages))
	}

	// Find sequences for dlq-1 and dlq-2.
	var seq1, seq2 uint64
	for _, m := range listResp.Messages {
		switch m.ExchangeID {
		case "dlq-1":
			seq1 = m.Sequence
		case "dlq-2":
			seq2 = m.Sequence
		}
	}
	if seq1 == 0 || seq2 == 0 {
		t.Fatalf("missing sequences in DLQ list: %+v", listResp.Messages)
	}

	resp, _ = doHTTPRequest(t, http.MethodGet, env.srv.URL+"/api/v1/dlq?limit=-1", nil, "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("GET /api/v1/dlq?limit=-1 status = %d, want 400", resp.StatusCode)
	}

	// GET /api/v1/dlq/{seq} -> 200, 400 on 0/non-numeric, 404 on unknown seq.
	resp, raw = doHTTPRequest(t, http.MethodGet, env.srv.URL+"/api/v1/dlq/"+strconv.FormatUint(seq1, 10), nil, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/dlq/%d status = %d, body=%s", seq1, resp.StatusCode, raw)
	}
	resp, _ = doHTTPRequest(t, http.MethodGet, env.srv.URL+"/api/v1/dlq/0", nil, "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("GET /api/v1/dlq/0 status = %d, want 400", resp.StatusCode)
	}
	resp, _ = doHTTPRequest(t, http.MethodGet, env.srv.URL+"/api/v1/dlq/99999", nil, "")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /api/v1/dlq/99999 status = %d, want 404", resp.StatusCode)
	}

	// POST /api/v1/dlq/{seq}/replay: 400 invalid base64, 404 unknown seq, 200 empty body (deletes seq2), 200 with deleteOnSuccess=false on seq1.
	resp, _ = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/dlq/"+strconv.FormatUint(seq1, 10)+"/replay",
		strings.NewReader(`{"overrideBodyBase64":"bad!base64"}`), "application/json")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid base64 DLQ replay status = %d, want 400", resp.StatusCode)
	}

	resp, _ = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/dlq/99999/replay", http.NoBody, "")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown seq DLQ replay status = %d, want 404", resp.StatusCode)
	}

	resp, raw = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/dlq/"+strconv.FormatUint(seq2, 10)+"/replay", http.NoBody, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("empty body DLQ replay status = %d, body=%s", resp.StatusCode, raw)
	}
	var res2 broker.ReplayResult
	if err := json.Unmarshal(raw, &res2); err != nil || res2.Status != store.AuditStatusOK {
		t.Fatalf("unexpected DLQ replay result: %+v (err=%v)", res2, err)
	}

	// seq2 should now be 404 after successful replay.
	resp, _ = doHTTPRequest(t, http.MethodGet, env.srv.URL+"/api/v1/dlq/"+strconv.FormatUint(seq2, 10), nil, "")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected seq2 deleted after replay, got status=%d", resp.StatusCode)
	}

	// Replay seq1 with deleteOnSuccess=false and base64 body + overrideHeaders.
	b64Body := base64.StdEncoding.EncodeToString([]byte(`{"fixed":true}`))
	resp, raw = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/dlq/"+strconv.FormatUint(seq1, 10)+"/replay",
		strings.NewReader(`{"overrideHeaders":{"X-Valid":"true"},"overrideBodyBase64":"`+b64Body+`","deleteOnSuccess":false}`), "application/json")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("DLQ replay with deleteOnSuccess=false status = %d, body=%s", resp.StatusCode, raw)
	}

	// DELETE /api/v1/dlq/{seq1} -> 204, second DELETE -> 404, invalid seq -> 400.
	resp, _ = doHTTPRequest(t, http.MethodDelete, env.srv.URL+"/api/v1/dlq/"+strconv.FormatUint(seq1, 10), nil, "")
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE /api/v1/dlq/%d status = %d, want 204", seq1, resp.StatusCode)
	}
	resp, _ = doHTTPRequest(t, http.MethodDelete, env.srv.URL+"/api/v1/dlq/"+strconv.FormatUint(seq1, 10), nil, "")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("second DELETE /api/v1/dlq/%d status = %d, want 404", seq1, resp.StatusCode)
	}
	resp, _ = doHTTPRequest(t, http.MethodDelete, env.srv.URL+"/api/v1/dlq/0", nil, "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("DELETE /api/v1/dlq/0 status = %d, want 400", resp.StatusCode)
	}

	// POST /api/v1/dlq/replay-batch with empty POST body.
	publishDLQ("dlq-b1", "true", []byte(`{"b":1}`))
	publishDLQ("dlq-b2", "false", []byte(`{"b":2}`))
	resp, raw = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/dlq/replay-batch", http.NoBody, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/v1/dlq/replay-batch status = %d, body=%s", resp.StatusCode, raw)
	}
	var batchRes replay.DLQBatchReplayResult
	if err := json.Unmarshal(raw, &batchRes); err != nil {
		t.Fatal(err)
	}
	if batchRes.Attempted != 2 || batchRes.Succeeded != 1 || batchRes.Failed != 1 {
		t.Fatalf("unexpected batchRes: %+v", batchRes)
	}

	// POST /api/v1/dlq/purge with empty body -> 204.
	resp, _ = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/dlq/purge", http.NoBody, "")
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("POST /api/v1/dlq/purge empty body status = %d, want 204", resp.StatusCode)
	}

	// Publish one more and purge with subject filter -> 204.
	publishDLQ("dlq-p1", "false", []byte(`{"p":1}`))
	resp, _ = doHTTPRequest(t, http.MethodPost, env.srv.URL+"/api/v1/dlq/purge",
		strings.NewReader(`{"subject":"siroq.dlq.orders.ingest"}`), "application/json")
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("POST /api/v1/dlq/purge subject status = %d, want 204", resp.StatusCode)
	}

	resp, raw = doHTTPRequest(t, http.MethodGet, env.srv.URL+"/api/v1/dlq", nil, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/dlq after purge status = %d, body=%s", resp.StatusCode, raw)
	}
	if err := json.Unmarshal(raw, &listResp); err != nil || len(listResp.Messages) != 0 {
		t.Fatalf("expected empty DLQ after purge, got %+v (err=%v)", listResp.Messages, err)
	}
}
