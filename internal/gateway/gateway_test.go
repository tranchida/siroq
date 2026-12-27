package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	siroqv1 "github.com/tranchida/siroq/gen/siroq/v1"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/gateway"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const validTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func validEnvelope(dest string, body []byte) *siroqv1.Envelope {
	return &siroqv1.Envelope{
		MessageId:     "01944000-0000-7000-8000-000000000001",
		CorrelationId: "corr-gw-001",
		Source:        "erp-orders",
		Type:          "order.created.v1",
		Destination:   dest,
		ContentType:   "application/json",
		Timestamp:     timestamppb.Now(),
		Traceparent:   validTraceparent,
		Headers:       map[string]string{"region": "EU"},
		Body:          body,
	}
}

func TestValidateEnvelope(t *testing.T) {
	t.Parallel()

	if err := gateway.ValidateEnvelope(validEnvelope("orders.ingest", []byte(`{"id":1}`)), gateway.ValidationOptions{}); err != nil {
		t.Fatalf("expected valid envelope, got %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*siroqv1.Envelope)
	}{
		{"missing message_id", func(e *siroqv1.Envelope) { e.MessageId = "" }},
		{"missing correlation_id", func(e *siroqv1.Envelope) { e.CorrelationId = "" }},
		{"invalid source", func(e *siroqv1.Envelope) { e.Source = "bad source!" }},
		{"invalid type", func(e *siroqv1.Envelope) { e.Type = "a" }},
		{"wildcard destination on publish", func(e *siroqv1.Envelope) { e.Destination = "orders.*" }},
		{"invalid traceparent", func(e *siroqv1.Envelope) { e.Traceparent = "not-a-traceparent" }},
		{"empty body and payload_ref", func(e *siroqv1.Envelope) { e.Body = nil; e.PayloadRef = "" }},
		{"header newline injection", func(e *siroqv1.Envelope) { e.Headers = map[string]string{"k": "v\r\ninjected"} }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := validEnvelope("orders.ingest", []byte(`{"id":1}`))
			tc.mutate(env)
			if err := gateway.ValidateEnvelope(env, gateway.ValidationOptions{}); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestGatewayPublishRequestSubscribeClaimCheckACLAndHTTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	brk, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: filepath.Join(t.TempDir(), "nats"),
		Port:     -1,
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	defer brk.Close()

	rawKey, keyHash, err := gateway.GenerateAPIKey()
	if err != nil {
		t.Fatal(err)
	}
	auth := gateway.NewAuthenticator(gateway.AuthOptions{
		AllowAnonymous: false,
		StaticPolicies: []gateway.KeyPolicy{
			{
				ID:               "k-erp",
				Name:             "erp-orders-key",
				KeyHash:          keyHash,
				SourceApp:        "erp-orders",
				AllowedPublish:   []string{"orders.>"},
				AllowedSubscribe: []string{"orders.>"},
				Enabled:          true,
			},
		},
	})

	srv, err := gateway.NewServer(gateway.Config{
		Broker:              brk,
		GRPCAddr:            "127.0.0.1:0",
		Authenticator:       auth,
		ClaimCheckThreshold: 128, // small threshold to exercise Claim-Check
	})
	if err != nil {
		t.Fatalf("gateway.NewServer() error = %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("srv.Start() error = %v", err)
	}
	defer srv.Stop()

	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}
	defer conn.Close()
	client := siroqv1.NewGatewayServiceClient(conn)

	// 1. Unauthenticated call is rejected.
	if _, err := client.Publish(ctx, validEnvelope("orders.ingest", []byte(`{"id":1}`))); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}

	authCtx := metadata.AppendToOutgoingContext(ctx, "x-api-key", rawKey)

	// 2. Destination ACL & SourceApp enforcement.
	if _, err := client.Publish(authCtx, validEnvelope("billing.secret", []byte(`{"id":1}`))); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for forbidden destination, got %v", err)
	}
	wrongSrc := validEnvelope("orders.ingest", []byte(`{"id":1}`))
	wrongSrc.Source = "impostor-app"
	if _, err := client.Publish(authCtx, wrongSrc); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for mismatched source, got %v", err)
	}

	// 3. Publish with IdempotencyKey deduplication + Claim-Check (> 128 bytes).
	largeBody := bytes.Repeat([]byte("A"), 256)
	env := validEnvelope("orders.ingest", largeBody)
	env.IdempotencyKey = "idem-order-42"

	ack1, err := client.Publish(authCtx, env)
	if err != nil {
		t.Fatalf("Publish 1 error = %v", err)
	}
	if ack1.Stream != broker.StreamMessages || ack1.Duplicate {
		t.Fatalf("unexpected ack1: %+v", ack1)
	}
	ack2, err := client.Publish(authCtx, env)
	if err != nil {
		t.Fatalf("Publish 2 error = %v", err)
	}
	if !ack2.Duplicate {
		t.Fatalf("expected second publish with same idempotency_key to be duplicate=true, got %+v", ack2)
	}

	// 4. Subscribe receives the Claim-Check hydrated body, supports Nack retry + Ack + permanent DLQ.
	subStream, err := client.Subscribe(authCtx)
	if err != nil {
		t.Fatalf("Subscribe() error = %v", err)
	}
	if err := subStream.Send(&siroqv1.SubscribeRequest{
		Destination:   "orders.ingest",
		ConsumerGroup: "gw-test-workers",
		MaxInFlight:   8,
		Control:       &siroqv1.SubscribeRequest_Start{Start: true},
	}); err != nil {
		t.Fatalf("Send start error = %v", err)
	}

	del1, err := subStream.Recv()
	if err != nil {
		t.Fatalf("Recv 1 error = %v", err)
	}
	if !bytes.Equal(del1.Envelope.Body, largeBody) {
		t.Fatalf("Claim-Check body mismatch: got len=%d want %d", len(del1.Envelope.Body), len(largeBody))
	}
	if del1.Envelope.PayloadRef == "" {
		t.Fatal("expected PayloadRef to be populated for Claim-Check message")
	}
	if del1.Envelope.Traceparent != validTraceparent || del1.Envelope.Headers["region"] != "EU" {
		t.Fatalf("envelope metadata not preserved: %+v", del1.Envelope)
	}

	// Nack with retry (term=false) -> redelivered with attempt=2, then Ack!
	if err := subStream.Send(&siroqv1.SubscribeRequest{
		Control: &siroqv1.SubscribeRequest_Nack{Nack: &siroqv1.NackMessage{
			DeliveryId: del1.DeliveryId,
			DelayMs:    50,
			Term:       false,
			Reason:     "transient retry",
		}},
	}); err != nil {
		t.Fatalf("Send nack error = %v", err)
	}

	del2, err := subStream.Recv()
	if err != nil {
		t.Fatalf("Recv 2 error = %v", err)
	}
	if del2.Attempt < 2 {
		t.Fatalf("expected attempt >= 2 after nack, got %d", del2.Attempt)
	}
	if err := subStream.Send(&siroqv1.SubscribeRequest{
		Control: &siroqv1.SubscribeRequest_Ack{Ack: &siroqv1.AckMessage{DeliveryId: del2.DeliveryId}},
	}); err != nil {
		t.Fatalf("Send ack error = %v", err)
	}

	// Publish a poison message and permanently Nack (term=true) -> lands in SIROQ_DLQ!
	poison := validEnvelope("orders.ingest", []byte(`{"poison":true}`))
	poison.MessageId = "01944000-0000-7000-8000-000000000099"
	if _, err := client.Publish(authCtx, poison); err != nil {
		t.Fatalf("Publish poison error = %v", err)
	}
	delPoison, err := subStream.Recv()
	if err != nil {
		t.Fatalf("Recv poison error = %v", err)
	}
	if err := subStream.Send(&siroqv1.SubscribeRequest{
		Control: &siroqv1.SubscribeRequest_Nack{Nack: &siroqv1.NackMessage{
			DeliveryId: delPoison.DeliveryId,
			Term:       true,
			Reason:     "permanent schema violation",
		}},
	}); err != nil {
		t.Fatalf("Send permanent nack error = %v", err)
	}
	_ = subStream.CloseSend()

	// Wait for DLQ message to appear in SIROQ_DLQ.
	var dlqMsgs []broker.DLQMessage
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		dlqMsgs, err = brk.ListDLQMessages(ctx, "", 10)
		if err == nil && len(dlqMsgs) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(dlqMsgs) == 0 || !strings.Contains(dlqMsgs[0].Error, "permanent schema violation") {
		t.Fatalf("expected permanent nack message in SIROQ_DLQ, got %+v", dlqMsgs)
	}

	// 5. Synchronous Request-Reply over NATS Core.
	responder, err := brk.Conn().Subscribe("siroq.req.orders.quote", func(m *nats.Msg) {
		reply := &nats.Msg{
			Header: nats.Header{
				gateway.HeaderCorrelationID: []string{m.Header.Get(gateway.HeaderCorrelationID)},
				gateway.HeaderTraceparent:   []string{m.Header.Get(gateway.HeaderTraceparent)},
				gateway.HeaderContentType:   []string{"application/json"},
				gateway.HeaderSource:        []string{"pricing-service"},
				gateway.HeaderType:          []string{"order.quote.v1"},
			},
			Data: []byte(`{"price":99.5}`),
		}
		_ = m.RespondMsg(reply)
	})
	if err != nil {
		t.Fatalf("Subscribe responder error = %v", err)
	}
	defer func() { _ = responder.Unsubscribe() }()
	_ = brk.Conn().Flush()

	quoteReply, err := client.Request(authCtx, validEnvelope("orders.quote", []byte(`{"sku":"ABC"}`)))
	if err != nil {
		t.Fatalf("Request() error = %v", err)
	}
	if string(quoteReply.Body) != `{"price":99.5}` || quoteReply.Traceparent != validTraceparent {
		t.Fatalf("unexpected quote reply: %+v", quoteReply)
	}

	// 6. HTTP/JSON Fallback (/gateway/v1/publish and /gateway/v1/request).
	httpTS := httptest.NewServer(gateway.NewHTTPHandler(srv))
	defer httpTS.Close()

	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, httpTS.URL+"/gateway/v1/publish", strings.NewReader(`{"via":"http"}`))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	req.Header.Set(gateway.HeaderDestination, "orders.http")
	req.Header.Set(gateway.HeaderSource, "erp-orders")
	req.Header.Set(gateway.HeaderType, "order.http.v1")
	req.Header.Set(gateway.HeaderCorrelationID, "corr-http-1")
	req.Header.Set(gateway.HeaderTraceparent, validTraceparent)
	req.Header.Set("Content-Type", "application/json")
	httpResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP publish error = %v", err)
	}
	defer httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusAccepted {
		t.Fatalf("HTTP publish status = %d, want 202", httpResp.StatusCode)
	}
	var pubResp map[string]any
	if err := json.NewDecoder(httpResp.Body).Decode(&pubResp); err != nil {
		t.Fatalf("decode HTTP publish response: %v", err)
	}
	if pubResp["stream"] != broker.StreamMessages {
		t.Fatalf("unexpected HTTP publish response: %+v", pubResp)
	}
}
