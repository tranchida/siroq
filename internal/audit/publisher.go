package audit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/store"
)

// PublishMode controls how audit events are published onto SIROQ_AUDIT.
type PublishMode string

const (
	// ModeBestEffort enqueues audit events into a bounded in-memory ring/channel
	// and publishes them asynchronously, dropping events instead of blocking routes
	// when the buffer is saturated.
	ModeBestEffort PublishMode = "best-effort"
	// ModeStrictAck publishes audit events synchronously and awaits JetStream PubAck.
	ModeStrictAck PublishMode = "strict-ack"
)

const (
	defaultQueueCapacity       = 4096
	defaultWorkerPublishTimout = 5 * time.Second
)

// Event is the JSON envelope published onto SIROQ_AUDIT, matching store.AuditExchange 1:1.
type Event struct {
	ID               string            `json:"id"`
	CorrelationID    string            `json:"correlationId"`
	ParentExchangeID string            `json:"parentExchangeId,omitempty"`
	MediationName    string            `json:"mediationName"`
	MediationVersion string            `json:"mediationVersion"`
	RouteID          string            `json:"routeId"`
	EngineID         string            `json:"engineId"`
	SourceApp        string            `json:"sourceApp,omitempty"`
	MessageType      string            `json:"messageType,omitempty"`
	Status           string            `json:"status"`
	StartedAt        time.Time         `json:"startedAt"`
	DurationMs       int64             `json:"durationMs"`
	FromURI          string            `json:"fromUri,omitempty"`
	ErrorType        string            `json:"errorType,omitempty"`
	ErrorMessage     string            `json:"errorMessage,omitempty"`
	HeadersIn        map[string]string `json:"headersIn,omitempty"`
	HeadersOut       map[string]string `json:"headersOut,omitempty"`
	BodyInInline     []byte            `json:"bodyInInline,omitempty"`
	BodyInRef        string            `json:"bodyInRef,omitempty"`
	BodyInSize       int64             `json:"bodyInSize"`
	BodyOutInline    []byte            `json:"bodyOutInline,omitempty"`
	BodyOutRef       string            `json:"bodyOutRef,omitempty"`
	BodyOutSize      int64             `json:"bodyOutSize"`
	ReplayedBy       string            `json:"replayedBy,omitempty"`
	CreatedAt        time.Time         `json:"createdAt"`
	Steps            []store.AuditStep `json:"steps,omitempty"`
}

// ToAuditExchange converts an audit Event into a store.AuditExchange record.
func (e Event) ToAuditExchange() store.AuditExchange {
	return store.AuditExchange{
		ID:               e.ID,
		CorrelationID:    e.CorrelationID,
		ParentExchangeID: e.ParentExchangeID,
		MediationName:    e.MediationName,
		MediationVersion: e.MediationVersion,
		RouteID:          e.RouteID,
		EngineID:         e.EngineID,
		SourceApp:        e.SourceApp,
		MessageType:      e.MessageType,
		Status:           e.Status,
		StartedAt:        e.StartedAt,
		DurationMs:       e.DurationMs,
		FromURI:          e.FromURI,
		ErrorType:        e.ErrorType,
		ErrorMessage:     e.ErrorMessage,
		HeadersIn:        e.HeadersIn,
		HeadersOut:       e.HeadersOut,
		BodyInInline:     e.BodyInInline,
		BodyInRef:        e.BodyInRef,
		BodyInSize:       e.BodyInSize,
		BodyOutInline:    e.BodyOutInline,
		BodyOutRef:       e.BodyOutRef,
		BodyOutSize:      e.BodyOutSize,
		ReplayedBy:       e.ReplayedBy,
		CreatedAt:        e.CreatedAt,
		Steps:            e.Steps,
	}
}

// Publisher publishes audit Event records to the SIROQ_AUDIT JetStream stream.
type Publisher struct {
	broker *broker.Broker
	mode   PublishMode
	logger *slog.Logger

	mu        sync.RWMutex
	closed    bool
	ch        chan Event
	done      chan struct{}
	closeOnce sync.Once

	workerCtx    context.Context
	workerCancel context.CancelFunc

	dropped atomic.Uint64
}

// NewPublisher creates a Publisher configured for best-effort (default) or strict-ack mode.
func NewPublisher(brk *broker.Broker, mode PublishMode, logger *slog.Logger) *Publisher {
	if mode == "" || mode != ModeStrictAck {
		mode = ModeBestEffort
	}
	if logger == nil {
		logger = slog.Default()
	}

	p := &Publisher{
		broker: brk,
		mode:   mode,
		logger: logger.With("component", "audit-publisher", "mode", string(mode)),
	}

	if mode == ModeBestEffort {
		p.ch = make(chan Event, defaultQueueCapacity)
		p.done = make(chan struct{})
		p.workerCtx, p.workerCancel = context.WithCancel(context.Background())
		go p.worker()
	}

	return p
}

// Publish emits an audit event according to the publisher's mode.
func (p *Publisher) Publish(ctx context.Context, evt Event) error {
	if p == nil {
		return errors.New("audit publisher is nil")
	}

	if p.mode == ModeStrictAck {
		p.mu.RLock()
		closed := p.closed
		p.mu.RUnlock()
		if closed {
			return errors.New("audit publisher is closed")
		}
		if ctx == nil {
			ctx = context.Background()
		}
		return p.publishJS(ctx, evt)
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		n := p.dropped.Add(1)
		p.logger.Warn("audit event dropped because publisher is closing", "exchangeId", evt.ID, "dropped", n)
		return errors.New("audit publisher is closed")
	}

	select {
	case p.ch <- evt:
		return nil
	default:
		n := p.dropped.Add(1)
		p.logger.Warn("audit event queue full; event dropped", "exchangeId", evt.ID, "dropped", n)
		return errors.New("audit publisher queue full")
	}
}

// Dropped returns the number of audit events dropped due to queue saturation or shutdown.
func (p *Publisher) Dropped() uint64 {
	if p == nil {
		return 0
	}
	return p.dropped.Load()
}

// Close signals the background worker (if any) to drain queued events and waits
// until draining completes or ctx is cancelled.
func (p *Publisher) Close(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		if p.ch != nil {
			close(p.ch)
		}
		p.mu.Unlock()
	})

	if p.mode != ModeBestEffort || p.done == nil {
		return nil
	}

	select {
	case <-p.done:
		p.workerCancel()
		return nil
	case <-ctx.Done():
		p.workerCancel()
		<-p.done
		return ctx.Err()
	}
}

func (p *Publisher) worker() {
	defer close(p.done)

	for evt := range p.ch {
		if p.workerCtx.Err() != nil {
			p.dropped.Add(1)
			continue
		}
		pubCtx, cancel := context.WithTimeout(p.workerCtx, defaultWorkerPublishTimout)
		err := p.publishJS(pubCtx, evt)
		cancel()
		if err != nil {
			p.logger.Warn("failed to publish audit event to JetStream",
				"exchangeId", evt.ID,
				"mediation", evt.MediationName,
				"route", evt.RouteID,
				"error", err,
			)
		}
	}
}

func (p *Publisher) publishJS(ctx context.Context, evt Event) error {
	if p.broker == nil || p.broker.JetStream() == nil {
		return errors.New("broker JetStream is not initialized")
	}
	raw, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshaling audit event %s: %w", evt.ID, err)
	}
	subject := broker.AuditSubject(evt.MediationName, evt.RouteID)
	if _, err := p.broker.JetStream().Publish(ctx, subject, raw, jetstream.WithExpectStream(broker.StreamAudit)); err != nil {
		return fmt.Errorf("publishing audit event %s to %s: %w", evt.ID, subject, err)
	}
	return nil
}
