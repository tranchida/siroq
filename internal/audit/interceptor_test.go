package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/tranchida/gocamel"
	camelNATS "github.com/tranchida/gocamel/components/nats"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/store"
)

func openTestBroker(t *testing.T) *broker.Broker {
	t.Helper()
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
	t.Cleanup(brk.Close)
	return brk
}

func readAllAuditEvents(t *testing.T, brk *broker.Broker) []Event {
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

	var events []Event
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		raw, err := stream.GetMsg(ctx, seq)
		if err != nil {
			continue
		}
		var evt Event
		if err := json.Unmarshal(raw.Data, &evt); err != nil {
			t.Fatalf("unmarshal audit event seq %d: %v", seq, err)
		}
		events = append(events, evt)
	}
	return events
}

type fakeJSAck struct{}

func (fakeJSAck) Ack() error                        { return nil }
func (fakeJSAck) DoubleAck(context.Context) error   { return nil }
func (fakeJSAck) Nak() error                        { return nil }
func (fakeJSAck) NakWithDelay(time.Duration) error  { return nil }
func (fakeJSAck) Term() error                       { return nil }
func (fakeJSAck) TermWithReason(string) error       { return nil }
func (fakeJSAck) InProgress() error                 { return nil }
func (fakeJSAck) Settled() bool                     { return false }

func TestPublisherBestEffortDrainAndDrop(t *testing.T) {
	t.Parallel()

	brk := openTestBroker(t)
	pub := NewPublisher(brk, ModeBestEffort, slog.New(slog.NewTextHandler(io.Discard, nil)))

	evt := Event{
		ID:            "ex-drain-1",
		CorrelationID: "corr-1",
		MediationName: "orders",
		RouteID:       "ingest",
		EngineID:      "eng-1",
		Status:        store.AuditStatusOK,
		StartedAt:     time.Now().UTC(),
		CreatedAt:     time.Now().UTC(),
	}
	if err := pub.Publish(context.Background(), evt); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pub.Close(closeCtx); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	events := readAllAuditEvents(t, brk)
	if len(events) != 1 || events[0].ID != "ex-drain-1" {
		t.Fatalf("expected 1 drained audit event, got %+v", events)
	}

	// Publishing after Close increments Dropped and returns error without panic.
	if err := pub.Publish(context.Background(), evt); err == nil {
		t.Fatal("expected error publishing to closed publisher")
	}
	if pub.Dropped() != 1 {
		t.Fatalf("Dropped() = %d, want 1", pub.Dropped())
	}

	// Queue saturation test on nil-broker best-effort publisher with worker stalled?
	// Using a cancelled worker or verifying capacity directly:
	sat := &Publisher{
		mode:   ModeBestEffort,
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ch:     make(chan Event, 2),
		done:   make(chan struct{}),
	}
	close(sat.done)
	if err := sat.Publish(context.Background(), evt); err != nil {
		t.Fatalf("Publish 1 error = %v", err)
	}
	if err := sat.Publish(context.Background(), evt); err != nil {
		t.Fatalf("Publish 2 error = %v", err)
	}
	if err := sat.Publish(context.Background(), evt); err == nil {
		t.Fatal("expected queue full error on 3rd publish")
	}
	if sat.Dropped() != 1 {
		t.Fatalf("sat.Dropped() = %d, want 1", sat.Dropped())
	}
}

func TestInterceptorFullMaskingSnapshotAndClaimCheck(t *testing.T) {
	t.Parallel()

	brk := openTestBroker(t)
	pub := NewPublisher(brk, ModeStrictAck, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer pub.Close(context.Background())

	policy := bundle.AuditConfig{
		Level:           "FULL",
		MaxPayloadBytes: 64,
		MaskHeaders:     []string{"X-Partner-Secret"},
		MaskJSONPaths:   []string{"$.customer.ssn", "$.token"},
	}
	masker, err := NewMasker(policy, []string{"topsecret99"})
	if err != nil {
		t.Fatalf("NewMasker() error = %v", err)
	}

	camelCtx := gocamel.NewCamelContext()
	route := camelCtx.CreateRoute().SetID("ingest-route").EnableMessageHistory()
	route.Intercept(NewInterceptor(InterceptorConfig{
		MediationName:    "orders",
		MediationVersion: "1.0.0",
		EngineID:         "eng-1",
		FromURI:          "http://0.0.0.0:8080/orders?apiKey=topsecret99",
		Policy:           policy,
		Masker:           masker,
		Broker:           brk,
		Publisher:        pub,
	}))
	route.ProcessFunc(func(ex *gocamel.Exchange) error {
		// Mutate In headers and body inside route to prove input snapshot was taken pre-exec!
		ex.In.SetHeader("X-Mutated-In-Route", "yes")
		ex.In.SetBody([]byte(`{"mutated":true}`))
		ex.Out.SetHeader("Set-Cookie", "sid=abc")
		ex.Out.SetHeader("X-Out-Note", "ref=topsecret99")
		ex.Out.SetBody([]byte(`{"token":"secret-out","status":"accepted","padding":"0123456789012345678901234567890123456789"}`))
		return nil
	})

	ex := gocamel.NewExchange(context.Background())
	ex.In.SetHeader("Authorization", "Bearer abc")
	ex.In.SetHeader("X-Partner-Secret", "partner-123")
	ex.In.SetHeader("X-Trace", "secret=topsecret99")
	ex.In.SetHeader(HeaderSource, "portal")
	ex.In.SetHeader(HeaderType, "OrderCreated")
	ex.In.SetBody([]byte(`{"customer":{"ssn":"123-45-6789","name":"Alice"},"note":"hello world 12345678901234567890"}`))

	if err := route.Process(ex); err != nil {
		t.Fatalf("route.Process() error = %v", err)
	}

	// Canonical headers assigned on exchange.
	exID, ok := ex.In.GetHeaderAsString(HeaderExchangeID)
	if !ok || exID == "" {
		t.Fatal("missing X-Siroq-Exchange-Id")
	}
	if corrID, ok := ex.In.GetHeaderAsString(HeaderCorrelationID); !ok || corrID == "" {
		t.Fatal("missing X-Siroq-Correlation-Id")
	}
	if med, _ := ex.In.GetHeaderAsString(HeaderMediation); med != "orders" {
		t.Fatalf("X-Siroq-Mediation = %q, want orders", med)
	}
	if rid, _ := ex.In.GetHeaderAsString(HeaderRouteID); rid != "ingest-route" {
		t.Fatalf("X-Siroq-Route-Id = %q, want ingest-route", rid)
	}

	events := readAllAuditEvents(t, brk)
	if len(events) != 1 {
		t.Fatalf("expected 1 audit event, got %d", len(events))
	}
	evt := events[0]
	if evt.ID != exID || evt.Status != store.AuditStatusOK {
		t.Fatalf("unexpected event identity/status: %+v", evt)
	}
	if evt.SourceApp != "portal" || evt.MessageType != "OrderCreated" {
		t.Fatalf("unexpected source/type: %+v", evt)
	}
	if evt.FromURI != "http://0.0.0.0:8080/orders?apiKey=[REDACTED]" {
		t.Fatalf("FromURI not scrubbed: %q", evt.FromURI)
	}

	// Input snapshot must NOT include X-Mutated-In-Route, and sensitive headers must be masked.
	if _, mutated := evt.HeadersIn["X-Mutated-In-Route"]; mutated {
		t.Fatal("HeadersIn was captured after route mutation")
	}
	if evt.HeadersIn["Authorization"] != RedactedValue || evt.HeadersIn["X-Partner-Secret"] != RedactedValue {
		t.Fatalf("HeadersIn not masked: %+v", evt.HeadersIn)
	}
	if evt.HeadersIn["X-Trace"] != "secret=[REDACTED]" {
		t.Fatalf("HeadersIn secret not scrubbed: %+v", evt.HeadersIn)
	}
	if evt.HeadersOut["Set-Cookie"] != RedactedValue || evt.HeadersOut["X-Out-Note"] != "ref=[REDACTED]" {
		t.Fatalf("HeadersOut not masked/scrubbed: %+v", evt.HeadersOut)
	}

	// Claim Check externalized both masked payloads (> 64 bytes).
	if evt.BodyInRef != exID+".in" || len(evt.BodyInInline) != 0 {
		t.Fatalf("expected externalized BodyInRef=%q, got ref=%q inline=%d", exID+".in", evt.BodyInRef, len(evt.BodyInInline))
	}
	if evt.BodyOutRef != exID+".out" || len(evt.BodyOutInline) != 0 {
		t.Fatalf("expected externalized BodyOutRef=%q, got ref=%q inline=%d", exID+".out", evt.BodyOutRef, len(evt.BodyOutInline))
	}

	storedIn, err := brk.GetPayload(context.Background(), evt.BodyInRef)
	if err != nil {
		t.Fatalf("GetPayload(%s) error = %v", evt.BodyInRef, err)
	}
	if strings.Contains(string(storedIn), "123-45-6789") || !strings.Contains(string(storedIn), RedactedValue) {
		t.Fatalf("stored input payload not masked: %s", storedIn)
	}
	if strings.Contains(string(storedIn), "mutated") {
		t.Fatalf("stored input payload captured mutated body instead of pre-exec body: %s", storedIn)
	}

	storedOut, err := brk.GetPayload(context.Background(), evt.BodyOutRef)
	if err != nil {
		t.Fatalf("GetPayload(%s) error = %v", evt.BodyOutRef, err)
	}
	if strings.Contains(string(storedOut), "secret-out") || !strings.Contains(string(storedOut), RedactedValue) {
		t.Fatalf("stored output payload not masked: %s", storedOut)
	}

	// Message history mapped with zero CreatedAt.
	if len(evt.Steps) != 1 || evt.Steps[0].Status != store.AuditStatusOK || !evt.Steps[0].CreatedAt.IsZero() {
		t.Fatalf("unexpected steps: %+v", evt.Steps)
	}
}

func TestInterceptorDLQSeparationAndNoDoubleDLQ(t *testing.T) {
	t.Parallel()

	brk := openTestBroker(t)
	pub := NewPublisher(brk, ModeStrictAck, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer pub.Close(context.Background())

	policy := bundle.AuditConfig{
		Level:         "ON_ERROR",
		MaskJSONPaths: []string{"$.ssn"},
	}
	masker, err := NewMasker(policy, []string{"dbsecret42"})
	if err != nil {
		t.Fatalf("NewMasker() error = %v", err)
	}

	// 1. Unhandled error without JetStreamAck -> publishes UNMASKED payload to SIROQ_DLQ, masked audit event with status DLQ.
	camelCtx1 := gocamel.NewCamelContext()
	r1 := camelCtx1.CreateRoute().SetID("r-unhandled").EnableMessageHistory()
	r1.Intercept(NewInterceptor(InterceptorConfig{
		MediationName:    "billing",
		MediationVersion: "1.0.0",
		EngineID:         "eng-1",
		Policy:           policy,
		Masker:           masker,
		Broker:           brk,
		Publisher:        pub,
	}))
	r1.ProcessFunc(func(ex *gocamel.Exchange) error {
		ex.In.SetBody([]byte("overwritten-in-route"))
		return errors.New("connection failed with dbsecret42")
	})

	origBody := []byte(`{"ssn":"999-00-1111","amount":42}`)
	ex1 := gocamel.NewExchange(context.Background())
	ex1.In.SetHeader("Authorization", "Bearer keep-for-dlq-or-business")
	ex1.In.SetBody(origBody)
	if err := r1.Process(ex1); err == nil {
		t.Fatal("expected error from r1")
	}

	dlqMsgs, err := brk.ListDLQMessages(context.Background(), "", 10)
	if err != nil {
		t.Fatalf("ListDLQMessages() error = %v", err)
	}
	if len(dlqMsgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(dlqMsgs))
	}
	if !bytes.Equal(dlqMsgs[0].Body, origBody) {
		t.Fatalf("DLQ body = %q, want unmasked original %q", dlqMsgs[0].Body, origBody)
	}
	if dlqMsgs[0].Error != "connection failed with [REDACTED]" {
		t.Fatalf("DLQ X-DLQ-Error = %q, want scrubbed error", dlqMsgs[0].Error)
	}

	// 2. Unhandled error WITH JetStreamAck -> status ERROR, NO duplicate DLQ publish.
	camelCtx2 := gocamel.NewCamelContext()
	r2 := camelCtx2.CreateRoute().SetID("r-js")
	r2.Intercept(NewInterceptor(InterceptorConfig{
		MediationName:    "billing",
		MediationVersion: "1.0.0",
		EngineID:         "eng-1",
		Policy:           policy,
		Masker:           masker,
		Broker:           brk,
		Publisher:        pub,
	}))
	r2.ProcessFunc(func(ex *gocamel.Exchange) error {
		return errors.New("js consumer transient failure")
	})
	ex2 := gocamel.NewExchange(context.Background())
	ex2.SetProperty(camelNATS.CamelNATSJetStreamAck, fakeJSAck{})
	ex2.In.SetBody([]byte(`{"ssn":"111-22-3333"}`))
	_ = r2.Process(ex2)

	// 3. Unhandled error on REPLAY -> status ERROR, NO DLQ publish (prevents infinite loop).
	ex3 := gocamel.NewExchange(context.Background())
	ex3.In.SetHeader(HeaderReplay, "true")
	ex3.In.SetHeader(HeaderParentExchangeID, "parent-1")
	ex3.In.SetBody([]byte(`{"ssn":"111-22-3333"}`))
	_ = r1.Process(ex3)

	// 4. DeadLetterChannel with handled=true -> IsDeadLettered checked BEFORE ErrStopRouting -> status DLQ, NO double DLQ.
	camelCtx4 := gocamel.NewCamelContext()
	defer func() { _ = camelCtx4.Stop() }()
	r4 := camelCtx4.CreateRoute().SetID("r-dlc").EnableMessageHistory()
	r4.SetErrorHandler(gocamel.NewDeadLetterChannel(camelCtx4, "mock:dlc", gocamel.DeadLetterHandled(true)))
	r4.Intercept(NewInterceptor(InterceptorConfig{
		MediationName:    "billing",
		MediationVersion: "1.0.0",
		EngineID:         "eng-1",
		Policy:           policy,
		Masker:           masker,
		Broker:           brk,
		Publisher:        pub,
	}))
	r4.ProcessFunc(func(ex *gocamel.Exchange) error {
		return errors.New("dlc caught with dbsecret42")
	})
	ex4 := gocamel.NewExchange(context.Background())
	ex4.In.SetBody([]byte(`{"ssn":"444-55-6666"}`))
	if err := r4.Process(ex4); !errors.Is(err, gocamel.ErrStopRouting) {
		t.Fatalf("expected ErrStopRouting from handled DLC, got %v", err)
	}

	// Verify DLQ still has ONLY the 1 message from step 1.
	dlqMsgsAfter, err := brk.ListDLQMessages(context.Background(), "", 10)
	if err != nil {
		t.Fatalf("ListDLQMessages() error = %v", err)
	}
	if len(dlqMsgsAfter) != 1 {
		t.Fatalf("expected still 1 DLQ message (no double DLQ), got %d", len(dlqMsgsAfter))
	}

	events := readAllAuditEvents(t, brk)
	if len(events) != 4 {
		t.Fatalf("expected 4 audit events, got %d", len(events))
	}
	if events[0].Status != store.AuditStatusDLQ || strings.Contains(string(events[0].BodyInInline), "999-00-1111") {
		t.Fatalf("event 0 (unhandled) unexpected: %+v", events[0])
	}
	if events[0].Steps[0].Status != store.AuditStatusError || events[0].Steps[0].ErrorMessage != "connection failed with [REDACTED]" {
		t.Fatalf("event 0 step unexpected: %+v", events[0].Steps)
	}
	if events[1].Status != store.AuditStatusError {
		t.Fatalf("event 1 (JetStreamAck) status = %q, want ERROR", events[1].Status)
	}
	if events[2].Status != store.AuditStatusError || events[2].ParentExchangeID != "parent-1" {
		t.Fatalf("event 2 (replay error) unexpected: %+v", events[2])
	}
	if events[3].Status != store.AuditStatusDLQ || events[3].ErrorMessage != "dlc caught with [REDACTED]" {
		t.Fatalf("event 3 (handled DLC) unexpected: %+v", events[3])
	}
}

func TestInterceptorPoliciesAndCancelledContext(t *testing.T) {
	t.Parallel()

	brk := openTestBroker(t)
	pub := NewPublisher(brk, ModeStrictAck, slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer pub.Close(context.Background())

	// ON_ERROR skips normal OK, MUST emit replay OK, and MUST honor ErrStopRouting as OK.
	camelCtx := gocamel.NewCamelContext()
	onErrPolicy := bundle.AuditConfig{Level: "ON_ERROR"}
	masker, _ := NewMasker(onErrPolicy, nil)

	r := camelCtx.CreateRoute().SetID("r-on-err").EnableMessageHistory()
	r.Intercept(NewInterceptor(InterceptorConfig{
		MediationName:    "orders",
		MediationVersion: "1.0.0",
		EngineID:         "eng-1",
		Policy:           onErrPolicy,
		Masker:           masker,
		Broker:           brk,
		Publisher:        pub,
	}))
	r.ProcessFunc(func(ex *gocamel.Exchange) error {
		if stop, _ := ex.In.GetHeaderAsBool("X-Stop"); stop {
			return gocamel.ErrStopRouting
		}
		return nil
	})

	// Normal OK -> skipped under ON_ERROR.
	exOK := gocamel.NewExchange(context.Background())
	exOK.In.SetBody([]byte("ok"))
	if err := r.Process(exOK); err != nil {
		t.Fatalf("exOK err = %v", err)
	}

	// ErrStopRouting -> classified OK, skipped under ON_ERROR, not sent to DLQ.
	exStop := gocamel.NewExchange(context.Background())
	exStop.In.SetHeader("X-Stop", true)
	if err := r.Process(exStop); !errors.Is(err, gocamel.ErrStopRouting) {
		t.Fatalf("exStop err = %v, want ErrStopRouting", err)
	}

	// Replay OK -> MUST emit under ON_ERROR!
	exReplay := gocamel.NewExchange(context.Background())
	exReplay.In.SetHeader(HeaderReplay, "true")
	exReplay.In.SetHeader(HeaderParentExchangeID, "orig-1")
	exReplay.In.SetHeader(HeaderReplayedBy, "alice")
	exReplay.In.SetBody([]byte("replayed"))
	if err := r.Process(exReplay); err != nil {
		t.Fatalf("exReplay err = %v", err)
	}

	// METADATA on OK -> omits bodies and steps, preserves BodyInSize/BodyOutSize.
	metaPolicy := bundle.AuditConfig{Level: "METADATA"}
	rMeta := camelCtx.CreateRoute().SetID("r-meta").EnableMessageHistory()
	rMeta.Intercept(NewInterceptor(InterceptorConfig{
		MediationName:    "orders",
		MediationVersion: "1.0.0",
		EngineID:         "eng-1",
		Policy:           metaPolicy,
		Masker:           masker,
		Broker:           brk,
		Publisher:        pub,
	}))
	rMeta.ProcessFunc(func(ex *gocamel.Exchange) error {
		ex.Out.SetBody([]byte("resp-12"))
		return nil
	})
	exMeta := gocamel.NewExchange(context.Background())
	exMeta.In.SetHeader("Authorization", "Bearer hide")
	exMeta.In.SetBody([]byte("12345"))
	if err := rMeta.Process(exMeta); err != nil {
		t.Fatalf("exMeta err = %v", err)
	}

	// OFF -> never emits even on error, even on replay.
	offPolicy := bundle.AuditConfig{Level: "OFF"}
	rOff := camelCtx.CreateRoute().SetID("r-off")
	rOff.Intercept(NewInterceptor(InterceptorConfig{
		MediationName:    "orders",
		MediationVersion: "1.0.0",
		EngineID:         "eng-1",
		Policy:           offPolicy,
		Masker:           masker,
		Broker:           brk,
		Publisher:        pub,
	}))
	rOff.ProcessFunc(func(ex *gocamel.Exchange) error {
		return errors.New("ignored by OFF audit")
	})
	exOff := gocamel.NewExchange(context.Background())
	exOff.SetProperty(camelNATS.CamelNATSJetStreamAck, fakeJSAck{})
	_ = rOff.Process(exOff)

	// Cancelled exchange context inside route still persists audit and DLQ via WithoutCancel.
	fullPolicy := bundle.AuditConfig{Level: "FULL"}
	rCancel := camelCtx.CreateRoute().SetID("r-cancel")
	rCancel.Intercept(NewInterceptor(InterceptorConfig{
		MediationName:    "orders",
		MediationVersion: "1.0.0",
		EngineID:         "eng-1",
		Policy:           fullPolicy,
		Masker:           masker,
		Broker:           brk,
		Publisher:        pub,
	}))
	cancelCtx, cancelFn := context.WithCancel(context.Background())
	rCancel.ProcessFunc(func(ex *gocamel.Exchange) error {
		cancelFn()
		return errors.New("failed after context cancel")
	})
	exCancel := gocamel.NewExchange(cancelCtx)
	exCancel.In.SetBody([]byte("must-survive-cancel"))
	_ = rCancel.Process(exCancel)

	events := readAllAuditEvents(t, brk)
	if len(events) != 3 {
		t.Fatalf("expected 3 audit events (replay OK, metadata OK, cancelled DLQ), got %d: %+v", len(events), events)
	}

	if events[0].RouteID != "r-on-err" || events[0].Status != store.AuditStatusOK ||
		events[0].ParentExchangeID != "orig-1" || events[0].ReplayedBy != "alice" {
		t.Fatalf("unexpected replay event: %+v", events[0])
	}

	if events[1].RouteID != "r-meta" || events[1].BodyInSize != 5 || events[1].BodyOutSize != 7 ||
		len(events[1].BodyInInline) != 0 || len(events[1].BodyOutInline) != 0 || len(events[1].Steps) != 0 ||
		events[1].HeadersIn["Authorization"] != RedactedValue {
		t.Fatalf("unexpected metadata event: %+v", events[1])
	}

	if events[2].RouteID != "r-cancel" || events[2].Status != store.AuditStatusDLQ {
		t.Fatalf("unexpected cancelled-ctx event: %+v", events[2])
	}

	// Ensure DLQ message was also persisted despite cancelled context.
	dlqMsgs, err := brk.ListDLQMessages(context.Background(), "", 10)
	if err != nil {
		t.Fatalf("ListDLQMessages() error = %v", err)
	}
	if len(dlqMsgs) != 1 || string(dlqMsgs[0].Body) != "must-survive-cancel" {
		t.Fatalf("unexpected DLQ messages: %+v", dlqMsgs)
	}

	// Double-check stream info ack/sequence sanity.
	stream, err := brk.JetStream().Stream(context.Background(), broker.StreamAudit)
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	if _, err := stream.Consumer(context.Background(), "nonexistent"); !errors.Is(err, jetstream.ErrConsumerNotFound) && err == nil {
		t.Fatal("expected error for nonexistent consumer")
	}
}
