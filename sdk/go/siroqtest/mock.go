package siroqtest

import (
	"context"
	"errors"
	"fmt"
	"sync"

	siroq "github.com/tranchida/siroq/sdk/go"
)

// Outcome describes how a subscribed handler settled a simulated delivery.
type Outcome string

const (
	OutcomeAck  Outcome = "ACK"
	OutcomeNack Outcome = "NACK"
	OutcomeDLQ  Outcome = "DLQ"
)

// RecordedMessage captures an envelope published via MockClient.
type RecordedMessage struct {
	siroq.RawMessage
	Sequence uint64
}

// MockClient is an in-memory Siroq SDK TestKit implementing siroq.ClientAPI
// with zero network or server dependencies.
type MockClient struct {
	source string

	mu            sync.RWMutex
	seq           uint64
	seenIdem      map[string]uint64
	published     []RecordedMessage
	requestStubs  map[string]func(ctx context.Context, req siroq.RawMessage) (*siroq.RawMessage, error)
	subscriptions map[string]siroq.RawHandler
}

// NewMockClient creates a MockClient configured for sourceApp (defaults to "test-app").
func NewMockClient(sourceApp ...string) *MockClient {
	src := "test-app"
	if len(sourceApp) > 0 && sourceApp[0] != "" {
		src = sourceApp[0]
	}
	return &MockClient{
		source:        src,
		seenIdem:      map[string]uint64{},
		requestStubs:  map[string]func(ctx context.Context, req siroq.RawMessage) (*siroq.RawMessage, error){},
		subscriptions: map[string]siroq.RawHandler{},
	}
}

// Publish validates the canonical envelope and records it in memory (including idempotency dedup).
func (m *MockClient) Publish(ctx context.Context, destination, msgType string, body []byte, opts ...siroq.PublishOption) (*siroq.PublishAck, error) {
	env, err := siroq.BuildEnvelope(ctx, m.source, destination, msgType, body, opts...)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if env.IdempotencyKey != "" {
		if prevSeq, dup := m.seenIdem[env.IdempotencyKey]; dup {
			return &siroq.PublishAck{
				MessageID: env.MessageId,
				Stream:    "SIROQ_MSG",
				Sequence:  prevSeq,
				Duplicate: true,
			}, nil
		}
	}

	m.seq++
	seq := m.seq
	if env.IdempotencyKey != "" {
		m.seenIdem[env.IdempotencyKey] = seq
	}

	hdrs := make(map[string]string, len(env.Headers))
	for k, v := range env.Headers {
		hdrs[k] = v
	}
	m.published = append(m.published, RecordedMessage{
		RawMessage: siroq.RawMessage{
			MessageID:      env.MessageId,
			CorrelationID:  env.CorrelationId,
			Source:         env.Source,
			Type:           env.Type,
			Destination:    env.Destination,
			ContentType:    env.ContentType,
			Timestamp:      env.Timestamp.AsTime().UTC(),
			IdempotencyKey: env.IdempotencyKey,
			Traceparent:    env.Traceparent,
			Tracestate:     env.Tracestate,
			Tenant:         env.Tenant,
			Priority:       int(env.Priority),
			Attempt:        1,
			Headers:        hdrs,
			Body:           append([]byte(nil), env.Body...),
		},
		Sequence: seq,
	})

	return &siroq.PublishAck{
		MessageID: env.MessageId,
		Stream:    "SIROQ_MSG",
		Sequence:  seq,
		Duplicate: false,
	}, nil
}

// OnRequest registers a responder stub for synchronous Request calls to destination.
func (m *MockClient) OnRequest(destination string, fn func(ctx context.Context, req siroq.RawMessage) (*siroq.RawMessage, error)) {
	m.mu.Lock()
	m.requestStubs[destination] = fn
	m.mu.Unlock()
}

// Request validates the outgoing envelope and dispatches it to the registered stub.
func (m *MockClient) Request(ctx context.Context, destination, msgType string, body []byte, opts ...siroq.PublishOption) (*siroq.RawMessage, error) {
	env, err := siroq.BuildEnvelope(ctx, m.source, destination, msgType, body, opts...)
	if err != nil {
		return nil, err
	}

	m.mu.RLock()
	fn, ok := m.requestStubs[env.Destination]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("siroqtest: no request stub registered for %q", env.Destination)
	}

	reqMsg := siroq.RawMessage{
		MessageID:     env.MessageId,
		CorrelationID: env.CorrelationId,
		Source:        env.Source,
		Type:          env.Type,
		Destination:   env.Destination,
		ContentType:   env.ContentType,
		Timestamp:     env.Timestamp.AsTime().UTC(),
		Traceparent:   env.Traceparent,
		Headers:       env.Headers,
		Body:          append([]byte(nil), env.Body...),
	}
	return fn(ctx, reqMsg)
}

// Subscribe registers handler for destination and blocks until ctx is canceled.
func (m *MockClient) Subscribe(ctx context.Context, destination, consumerGroup string, handler siroq.RawHandler, _ ...siroq.SubscribeOption) error {
	if handler == nil {
		return fmt.Errorf("%w: handler is required", siroq.ErrValidation)
	}
	m.mu.Lock()
	m.subscriptions[destination] = handler
	m.mu.Unlock()
	<-ctx.Done()
	return ctx.Err()
}

// Deliver invokes a registered subscriber for destination and reports ACK, NACK, or DLQ.
func (m *MockClient) Deliver(ctx context.Context, destination string, msg siroq.RawMessage) (Outcome, error) {
	m.mu.RLock()
	handler, ok := m.subscriptions[destination]
	m.mu.RUnlock()
	if !ok {
		return "", fmt.Errorf("siroqtest: no subscriber registered for %q", destination)
	}
	if msg.Attempt == 0 {
		msg.Attempt = 1
	}
	if msg.Traceparent == "" {
		msg.Traceparent = siroq.NewTraceparent()
	}
	err := handler(ctx, msg)
	if err == nil {
		return OutcomeAck, nil
	}
	if errors.Is(err, siroq.ErrPermanent) {
		return OutcomeDLQ, err
	}
	return OutcomeNack, err
}

// Published returns a snapshot of all messages published via MockClient.
func (m *MockClient) Published() []RecordedMessage {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]RecordedMessage, len(m.published))
	copy(out, m.published)
	return out
}

// Close implements siroq.ClientAPI.
func (m *MockClient) Close() error { return nil }
