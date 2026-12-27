package siroq_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/tranchida/siroq/internal/app"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/ctl"
	"github.com/tranchida/siroq/internal/gateway"
	siroq "github.com/tranchida/siroq/sdk/go"
	"github.com/tranchida/siroq/sdk/go/siroqtest"
)

type orderEvent struct {
	OrderID string  `json:"orderId"`
	Amount  float64 `json:"amount"`
}

func TestMockTestKitUnit(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mock := siroqtest.NewMockClient("erp-orders")

	// Client-side validation rejects empty/invalid type before network.
	if _, err := siroq.PublishJSON(ctx, mock, "orders.ingest", "x", orderEvent{OrderID: "1"}); !errors.Is(err, siroq.ErrValidation) {
		t.Fatalf("expected ErrValidation for invalid type, got %v", err)
	}

	// Valid typed JSON publish + idempotency dedup.
	ack1, err := siroq.PublishJSON(ctx, mock, "orders.ingest", "order.created.v1", orderEvent{OrderID: "ORD-1", Amount: 42.5},
		siroq.WithIdempotencyKey("ord-1"),
		siroq.WithMeta("region", "EU"),
	)
	if err != nil {
		t.Fatalf("PublishJSON() error = %v", err)
	}
	if ack1.Duplicate {
		t.Fatal("first publish must not be duplicate")
	}
	ack2, err := siroq.PublishJSON(ctx, mock, "orders.ingest", "order.created.v1", orderEvent{OrderID: "ORD-1", Amount: 42.5},
		siroq.WithIdempotencyKey("ord-1"),
	)
	if err != nil || !ack2.Duplicate {
		t.Fatalf("expected duplicate=true on second publish, got ack=%+v err=%v", ack2, err)
	}

	recorded := mock.Published()
	if len(recorded) != 1 || recorded[0].Source != "erp-orders" || recorded[0].Headers["region"] != "EU" || recorded[0].Traceparent == "" {
		t.Fatalf("unexpected recorded messages: %+v", recorded)
	}

	// Simulate Subscribe Ack / Nack / Permanent DLQ.
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_ = siroq.SubscribeJSON(subCtx, mock, "orders.validated", "workers", func(_ context.Context, msg siroq.Message[orderEvent]) error {
			switch msg.Body.OrderID {
			case "OK":
				return nil
			case "RETRY":
				return errors.New("temporary outage")
			default:
				return fmt.Errorf("%w: bad order", siroq.ErrPermanent)
			}
		})
	}()
	time.Sleep(30 * time.Millisecond)

	out, _ := mock.Deliver(ctx, "orders.validated", siroq.RawMessage{Body: []byte(`{"orderId":"OK"}`)})
	if out != siroqtest.OutcomeAck {
		t.Fatalf("outcome = %s, want ACK", out)
	}
	out, _ = mock.Deliver(ctx, "orders.validated", siroq.RawMessage{Body: []byte(`{"orderId":"RETRY"}`)})
	if out != siroqtest.OutcomeNack {
		t.Fatalf("outcome = %s, want NACK", out)
	}
	out, _ = mock.Deliver(ctx, "orders.validated", siroq.RawMessage{Body: []byte(`{"orderId":"POISON"}`)})
	if out != siroqtest.OutcomeDLQ {
		t.Fatalf("outcome = %s, want DLQ", out)
	}
}

func TestGoSDKComplianceAgainstSiroqStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	allowAnon := false
	rt, err := app.StartAllInOne(ctx, app.AllInOneConfig{
		HTTPAddr:              "127.0.0.1:0",
		GRPCAddr:              "127.0.0.1:0",
		DataDir:               t.TempDir(),
		NATSPort:              -1,
		Group:                 "default",
		EngineID:              "go-ctk-engine",
		GatewayAllowAnonymous: &allowAnon,
	})
	if err != nil {
		t.Fatalf("StartAllInOne() error = %v", err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutCancel()
		_ = rt.Shutdown(shutCtx)
	}()

	// Create a scoped SDK API key via Control Plane API (synced live to Gateway via NATS KV).
	ctlClient := ctl.NewClient("http://" + rt.HTTPAddr)
	keyRes, err := ctlClient.CreateSDKKey(ctx, controlplane.CreateSDKKeyParams{
		Name:             "go-ctk-key",
		SourceApp:        "go-ctk-app",
		AllowedPublish:   []string{"ctk.>"},
		AllowedSubscribe: []string{"ctk.>"},
	})
	if err != nil {
		t.Fatalf("CreateSDKKey() error = %v", err)
	}
	time.Sleep(150 * time.Millisecond) // allow KV watch sync

	sdkClient, err := siroq.NewClient(
		siroq.WithEndpoint(rt.GRPCAddr),
		siroq.WithSource("go-ctk-app"),
		siroq.WithAPIKey(keyRes.APIKey),
		siroq.WithNackDelay(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	defer sdkClient.Close()

	// 1. Publish + Idempotency + W3C traceparent & CorrelationID propagation.
	wantTP := "00-11111111111111111111111111111111-2222222222222222-01"
	pubCtx := siroq.ContextWithTraceparent(siroq.ContextWithCorrelationID(ctx, "corr-go-ctk"), wantTP)

	ack1, err := siroq.PublishJSON(pubCtx, sdkClient, "ctk.orders", "order.created.v1", orderEvent{OrderID: "GO-1", Amount: 99},
		siroq.WithIdempotencyKey("go-ctk-idem-1"),
		siroq.WithMeta("region", "CH"),
	)
	if err != nil || ack1.Duplicate {
		t.Fatalf("PublishJSON 1 failed: ack=%+v err=%v", ack1, err)
	}
	ack2, err := siroq.PublishJSON(pubCtx, sdkClient, "ctk.orders", "order.created.v1", orderEvent{OrderID: "GO-1", Amount: 99},
		siroq.WithIdempotencyKey("go-ctk-idem-1"),
	)
	if err != nil || !ack2.Duplicate {
		t.Fatalf("PublishJSON 2 expected duplicate: ack=%+v err=%v", ack2, err)
	}

	// 2. ACL rejection on forbidden destination.
	if _, err := siroq.PublishJSON(pubCtx, sdkClient, "forbidden.topic", "order.created.v1", orderEvent{OrderID: "X"}); err == nil {
		t.Fatal("expected ACL rejection for forbidden.topic")
	}

	// 3. Subscribe: retry once on transient error, then ACK.
	subCtx, subCancel := context.WithCancel(ctx)
	var attempts atomic.Int32
	received := make(chan siroq.Message[orderEvent], 1)
	go func() {
		_ = siroq.SubscribeJSON(subCtx, sdkClient, "ctk.orders", "go-ctk-group", func(_ context.Context, msg siroq.Message[orderEvent]) error {
			if attempts.Add(1) == 1 {
				return errors.New("transient error")
			}
			received <- msg
			subCancel()
			return nil
		})
	}()

	select {
	case msg := <-received:
		if msg.Body.OrderID != "GO-1" || msg.CorrelationID != "corr-go-ctk" || msg.Traceparent != wantTP || msg.Headers["region"] != "CH" {
			t.Fatalf("unexpected subscribed message: %+v", msg)
		}
		if msg.Attempt < 2 {
			t.Fatalf("expected attempt >= 2 after retry, got %d", msg.Attempt)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for subscribed message")
	}

	// 4. Request-Reply via direct NATS responder + Go SDK RequestJSON.
	nc, err := nats.Connect(rt.NATSURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	sub, err := nc.Subscribe("siroq.req.ctk.quote", func(m *nats.Msg) {
		_ = m.RespondMsg(&nats.Msg{
			Header: nats.Header{
				gateway.HeaderCorrelationID: []string{m.Header.Get(gateway.HeaderCorrelationID)},
				gateway.HeaderTraceparent:   []string{m.Header.Get(gateway.HeaderTraceparent)},
				gateway.HeaderContentType:   []string{"application/json"},
			},
			Data: []byte(`{"orderId":"GO-QUOTE","amount":123.45}`),
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	_ = nc.Flush()

	quoteResp, err := siroq.RequestJSON[orderEvent, orderEvent](pubCtx, sdkClient, "ctk.quote", "order.quote.v1", orderEvent{OrderID: "REQ"})
	if err != nil {
		t.Fatalf("RequestJSON() error = %v", err)
	}
	if quoteResp.Body.OrderID != "GO-QUOTE" || quoteResp.Traceparent != wantTP {
		t.Fatalf("unexpected RequestJSON reply: %+v", quoteResp)
	}
}
