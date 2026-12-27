package siroq

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	siroqv1 "github.com/tranchida/siroq/gen/siroq/v1"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/gateway"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	// ErrValidation indicates a client-side canonical envelope contract error caught before network I/O.
	ErrValidation = errors.New("siroq: envelope validation failed")
	// ErrPermanent wrapped/returned by a Subscribe handler routes the message immediately to DLQ (term=true).
	ErrPermanent = errors.New("siroq: permanent processing error")

	sourceRe      = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	typeRe        = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{1,127}$`)
	traceparentRe = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)
)

type ctxKey string

const (
	ctxKeyCorrelationID ctxKey = "siroq_correlation_id"
	ctxKeyTraceparent   ctxKey = "siroq_traceparent"
)

// ContextWithCorrelationID attaches a correlation ID to ctx for automatic propagation.
func ContextWithCorrelationID(ctx context.Context, corrID string) context.Context {
	return context.WithValue(ctx, ctxKeyCorrelationID, corrID)
}

// CorrelationIDFromContext extracts a correlation ID from ctx if present.
func CorrelationIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(ctxKeyCorrelationID).(string)
	return v
}

// ContextWithTraceparent attaches a W3C traceparent to ctx for automatic propagation.
func ContextWithTraceparent(ctx context.Context, tp string) context.Context {
	return context.WithValue(ctx, ctxKeyTraceparent, tp)
}

// TraceparentFromContext extracts a W3C traceparent from ctx if present.
func TraceparentFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(ctxKeyTraceparent).(string)
	return v
}

// NewTraceparent generates a valid W3C Trace Context traceparent ("00-<32hex>-<16hex>-01").
func NewTraceparent() string {
	var traceID [16]byte
	var spanID [8]byte
	_, _ = rand.Read(traceID[:])
	_, _ = rand.Read(spanID[:])
	return fmt.Sprintf("00-%s-%s-01", hex.EncodeToString(traceID[:]), hex.EncodeToString(spanID[:]))
}

// PublishAck confirms durable acceptance of a published message.
type PublishAck struct {
	MessageID string
	Stream    string
	Sequence  uint64
	Duplicate bool
}

// RawMessage is a decoded canonical Siroq envelope delivered to a subscriber or returned by Request.
type RawMessage struct {
	MessageID      string
	CorrelationID  string
	Source         string
	Type           string
	Destination    string
	ContentType    string
	Timestamp      time.Time
	IdempotencyKey string
	Traceparent    string
	Tracestate     string
	Tenant         string
	Priority       int
	Attempt        uint32
	Headers        map[string]string
	Body           []byte
	PayloadRef     string
}

// Message[T] is a typed JSON message delivered to SubscribeJSON handlers.
type Message[T any] struct {
	RawMessage
	Body T
}

// RawHandler processes raw canonical messages; returning nil ACKs, ErrPermanent routes to DLQ, other errors NACK/retry.
type RawHandler func(ctx context.Context, msg RawMessage) error

// ClientAPI is implemented by both *Client (real gRPC/NATS transport) and *siroqtest.MockClient.
type ClientAPI interface {
	Publish(ctx context.Context, destination, msgType string, body []byte, opts ...PublishOption) (*PublishAck, error)
	Request(ctx context.Context, destination, msgType string, body []byte, opts ...PublishOption) (*RawMessage, error)
	Subscribe(ctx context.Context, destination, consumerGroup string, handler RawHandler, opts ...SubscribeOption) error
	Close() error
}

// Option configures a Siroq SDK Client.
type Option func(*clientConfig)

type clientConfig struct {
	endpoint   string
	natsURL    string
	source     string
	apiKey     string
	tlsConfig  *tls.Config
	insecure   bool
	nackDelay  time.Duration
}

// WithEndpoint sets the Siroq gRPC Gateway host:port (e.g. "127.0.0.1:9443").
func WithEndpoint(endpoint string) Option {
	return func(c *clientConfig) { c.endpoint = endpoint }
}

// WithNATSDirect enables direct NATS JetStream transport (optional ultra-low-latency mode)
// preserving the exact same canonical Envelope contract and ClientAPI.
func WithNATSDirect(natsURL string) Option {
	return func(c *clientConfig) { c.natsURL = natsURL }
}

// WithSource sets the mandatory emitting application name (X-Siroq-Source).
func WithSource(source string) Option {
	return func(c *clientConfig) { c.source = source }
}

// WithAPIKey configures the SDK API key ("srq_...").
func WithAPIKey(apiKey string) Option {
	return func(c *clientConfig) { c.apiKey = apiKey }
}

// WithTLS configures TLS / mTLS for the gRPC connection.
func WithTLS(cfg *tls.Config) Option {
	return func(c *clientConfig) { c.tlsConfig = cfg; c.insecure = false }
}

// WithInsecure disables TLS on gRPC (for local/dev usage).
func WithInsecure() Option {
	return func(c *clientConfig) { c.insecure = true }
}

// WithNackDelay sets the backoff delay sent on transient Nack retries (default 200ms).
func WithNackDelay(d time.Duration) Option {
	return func(c *clientConfig) { c.nackDelay = d }
}

// PublishOption customizes an outgoing canonical Envelope.
type PublishOption func(*publishOpts)

type publishOpts struct {
	correlationID  string
	idempotencyKey string
	traceparent    string
	tracestate     string
	contentType    string
	ttl            time.Duration
	tenant         string
	priority       int
	meta           map[string]string
}

func WithCorrelationID(id string) PublishOption  { return func(o *publishOpts) { o.correlationID = id } }
func WithIdempotencyKey(k string) PublishOption  { return func(o *publishOpts) { o.idempotencyKey = k } }
func WithTraceparent(tp string) PublishOption    { return func(o *publishOpts) { o.traceparent = tp } }
func WithTracestate(ts string) PublishOption     { return func(o *publishOpts) { o.tracestate = ts } }
func WithContentType(ct string) PublishOption    { return func(o *publishOpts) { o.contentType = ct } }
func WithTTL(ttl time.Duration) PublishOption    { return func(o *publishOpts) { o.ttl = ttl } }
func WithTenant(tenant string) PublishOption     { return func(o *publishOpts) { o.tenant = tenant } }
func WithPriority(prio int) PublishOption        { return func(o *publishOpts) { o.priority = prio } }
func WithMeta(key, value string) PublishOption {
	return func(o *publishOpts) {
		if o.meta == nil {
			o.meta = make(map[string]string)
		}
		o.meta[key] = value
	}
}

// SubscribeOption customizes a durable subscription.
type SubscribeOption func(*subscribeOpts)

type subscribeOpts struct {
	maxInFlight int32
}

// WithMaxInFlight sets the maximum concurrent unacknowledged deliveries.
func WithMaxInFlight(n int32) SubscribeOption {
	return func(o *subscribeOpts) { o.maxInFlight = n }
}

// Client is the official Siroq Go SDK client enforcing the canonical Envelope contract.
type Client struct {
	cfg      clientConfig
	conn     *grpc.ClientConn
	rpc      siroqv1.GatewayServiceClient
	natsConn *nats.Conn
	natsJS   jetstream.JetStream
}

// NewClient initializes a Siroq SDK Client over gRPC (default) or direct NATS.
func NewClient(opts ...Option) (*Client, error) {
	cfg := clientConfig{
		insecure:  true,
		nackDelay: 200 * time.Millisecond,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if !sourceRe.MatchString(cfg.source) {
		return nil, fmt.Errorf("%w: valid source app name is required (got %q)", ErrValidation, cfg.source)
	}
	if cfg.endpoint == "" && cfg.natsURL == "" {
		return nil, fmt.Errorf("%w: WithEndpoint or WithNATSDirect is required", ErrValidation)
	}

	c := &Client{cfg: cfg}
	if cfg.natsURL != "" {
		nc, err := nats.Connect(cfg.natsURL, nats.Name("siroq-sdk-"+cfg.source))
		if err != nil {
			return nil, fmt.Errorf("siroq: connecting direct NATS %s: %w", cfg.natsURL, err)
		}
		js, err := jetstream.New(nc)
		if err != nil {
			nc.Close()
			return nil, fmt.Errorf("siroq: initializing JetStream: %w", err)
		}
		c.natsConn = nc
		c.natsJS = js
		return c, nil
	}

	var dialOpts []grpc.DialOption
	if cfg.tlsConfig != nil {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(cfg.tlsConfig)))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	conn, err := grpc.NewClient(cfg.endpoint, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("siroq: creating gRPC client for %s: %w", cfg.endpoint, err)
	}
	c.conn = conn
	c.rpc = siroqv1.NewGatewayServiceClient(conn)
	return c, nil
}

// Close releases underlying gRPC or NATS connections.
func (c *Client) Close() error {
	if c.natsConn != nil {
		c.natsConn.Close()
	}
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// Publish validates and sends a raw payload wrapped in Siroq's canonical Envelope.
func (c *Client) Publish(ctx context.Context, destination, msgType string, body []byte, opts ...PublishOption) (*PublishAck, error) {
	env, err := BuildEnvelope(ctx, c.cfg.source, destination, msgType, body, opts...)
	if err != nil {
		return nil, err
	}

	if c.natsJS != nil {
		msg := &nats.Msg{
			Subject: gateway.DestinationToSubject(env.Destination),
			Header:  gateway.EnvelopeToNATSHeaders(env),
			Data:    env.Body,
		}
		var pubOpts []jetstream.PublishOpt
		pubOpts = append(pubOpts, jetstream.WithExpectStream(broker.StreamMessages))
		if env.IdempotencyKey != "" {
			pubOpts = append(pubOpts, jetstream.WithMsgID(env.IdempotencyKey))
		}
		ack, err := c.natsJS.PublishMsg(ctx, msg, pubOpts...)
		if err != nil {
			return nil, err
		}
		return &PublishAck{
			MessageID: env.MessageId,
			Stream:    ack.Stream,
			Sequence:  ack.Sequence,
			Duplicate: ack.Duplicate,
		}, nil
	}

	ack, err := c.rpc.Publish(c.outgoingCtx(ctx), env)
	if err != nil {
		return nil, err
	}
	return &PublishAck{
		MessageID: ack.MessageId,
		Stream:    ack.Stream,
		Sequence:  ack.Sequence,
		Duplicate: ack.Duplicate,
	}, nil
}

// Request sends a synchronous Request-Reply canonical Envelope and returns the response message.
func (c *Client) Request(ctx context.Context, destination, msgType string, body []byte, opts ...PublishOption) (*RawMessage, error) {
	env, err := BuildEnvelope(ctx, c.cfg.source, destination, msgType, body, opts...)
	if err != nil {
		return nil, err
	}

	if c.natsConn != nil {
		msg := &nats.Msg{
			Subject: gateway.RequestSubject(env.Destination),
			Header:  gateway.EnvelopeToNATSHeaders(env),
			Data:    env.Body,
		}
		resp, err := c.natsConn.RequestMsgWithContext(ctx, msg)
		if err != nil {
			return nil, err
		}
		rm := protoToRawMessage(gateway.NATSMessageToEnvelope(env.Destination, resp.Header, resp.Data), 1)
		return &rm, nil
	}

	reply, err := c.rpc.Request(c.outgoingCtx(ctx), env)
	if err != nil {
		return nil, err
	}
	rm := protoToRawMessage(reply, 1)
	return &rm, nil
}

// Subscribe opens a durable streaming subscription and dispatches messages to handler until ctx is canceled.
func (c *Client) Subscribe(ctx context.Context, destination, consumerGroup string, handler RawHandler, opts ...SubscribeOption) error {
	if err := gateway.ValidateDestination(destination, true); err != nil {
		return fmt.Errorf("%w: %v", ErrValidation, err)
	}
	if strings.TrimSpace(consumerGroup) == "" {
		return fmt.Errorf("%w: consumerGroup is required", ErrValidation)
	}
	if handler == nil {
		return fmt.Errorf("%w: handler is required", ErrValidation)
	}
	so := subscribeOpts{maxInFlight: 32}
	for _, opt := range opts {
		if opt != nil {
			opt(&so)
		}
	}

	if c.natsJS != nil {
		return c.subscribeDirectNATS(ctx, destination, consumerGroup, so.maxInFlight, handler)
	}

	stream, err := c.rpc.Subscribe(c.outgoingCtx(ctx))
	if err != nil {
		return err
	}
	if err := stream.Send(&siroqv1.SubscribeRequest{
		Destination:   gateway.NormalizeDestination(destination),
		ConsumerGroup: consumerGroup,
		MaxInFlight:   so.maxInFlight,
		Control:       &siroqv1.SubscribeRequest_Start{Start: true},
	}); err != nil {
		return err
	}

	for {
		del, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}

		msg := protoToRawMessage(del.Envelope, del.Attempt)
		msgCtx := ContextWithCorrelationID(ctx, msg.CorrelationID)
		if msg.Traceparent != "" {
			msgCtx = ContextWithTraceparent(msgCtx, msg.Traceparent)
		}

		hErr := handler(msgCtx, msg)
		if hErr == nil {
			if err := stream.Send(&siroqv1.SubscribeRequest{
				Control: &siroqv1.SubscribeRequest_Ack{Ack: &siroqv1.AckMessage{DeliveryId: del.DeliveryId}},
			}); err != nil {
				return err
			}
			continue
		}

		isPerm := errors.Is(hErr, ErrPermanent)
		nack := &siroqv1.NackMessage{
			DeliveryId: del.DeliveryId,
			Term:       isPerm,
			Reason:     hErr.Error(),
		}
		if !isPerm && c.cfg.nackDelay > 0 {
			nack.DelayMs = c.cfg.nackDelay.Milliseconds()
		}
		if err := stream.Send(&siroqv1.SubscribeRequest{
			Control: &siroqv1.SubscribeRequest_Nack{Nack: nack},
		}); err != nil {
			return err
		}
	}
}

func (c *Client) subscribeDirectNATS(ctx context.Context, destination, consumerGroup string, maxInFlight int32, handler RawHandler) error {
	dest := gateway.NormalizeDestination(destination)
	durable := strings.NewReplacer(".", "_", "*", "star", ">", "all", "-", "_").Replace("siroq_sdk_" + consumerGroup + "_" + dest)
	cons, err := c.natsJS.CreateOrUpdateConsumer(ctx, broker.StreamMessages, jetstream.ConsumerConfig{
		Durable:       durable,
		FilterSubject: gateway.DestinationToSubject(dest),
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		MaxAckPending: int(maxInFlight),
	})
	if err != nil {
		return err
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		batch, err := cons.Fetch(16, jetstream.FetchMaxWait(300*time.Millisecond))
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		for m := range batch.Messages() {
			var attempt uint32 = 1
			if meta, mErr := m.Metadata(); mErr == nil && meta != nil && meta.NumDelivered > 0 {
				attempt = uint32(meta.NumDelivered)
			}
			msg := protoToRawMessage(gateway.NATSMessageToEnvelope(m.Subject(), m.Headers(), m.Data()), attempt)
			msgCtx := ContextWithCorrelationID(ctx, msg.CorrelationID)
			if msg.Traceparent != "" {
				msgCtx = ContextWithTraceparent(msgCtx, msg.Traceparent)
			}
			hErr := handler(msgCtx, msg)
			if hErr == nil {
				_ = m.Ack()
			} else if errors.Is(hErr, ErrPermanent) {
				_ = m.TermWithReason(hErr.Error())
			} else if c.cfg.nackDelay > 0 {
				_ = m.NakWithDelay(c.cfg.nackDelay)
			} else {
				_ = m.Nak()
			}
		}
	}
}

func (c *Client) outgoingCtx(ctx context.Context) context.Context {
	if c.cfg.apiKey == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "x-api-key", c.cfg.apiKey)
}

// PublishJSON marshals payload to JSON and publishes it with Content-Type "application/json".
func PublishJSON[T any](ctx context.Context, client ClientAPI, destination, msgType string, payload T, opts ...PublishOption) (*PublishAck, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("%w: marshaling JSON payload: %v", ErrValidation, err)
	}
	allOpts := append([]PublishOption{WithContentType("application/json")}, opts...)
	return client.Publish(ctx, destination, msgType, raw, allOpts...)
}

// RequestJSON marshals req as JSON, sends a synchronous Request, and unmarshals the JSON reply into Resp.
func RequestJSON[Req any, Resp any](ctx context.Context, client ClientAPI, destination, msgType string, req Req, opts ...PublishOption) (*Message[Resp], error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("%w: marshaling JSON request: %v", ErrValidation, err)
	}
	allOpts := append([]PublishOption{WithContentType("application/json")}, opts...)
	reply, err := client.Request(ctx, destination, msgType, raw, allOpts...)
	if err != nil {
		return nil, err
	}
	var decoded Resp
	if err := json.Unmarshal(reply.Body, &decoded); err != nil {
		return nil, fmt.Errorf("siroq: unmarshaling JSON response: %w", err)
	}
	return &Message[Resp]{RawMessage: *reply, Body: decoded}, nil
}

// SubscribeJSON subscribes to destination and unmarshals each delivery's JSON body into T.
// Malformed JSON deliveries return ErrPermanent so they route to DLQ instead of looping forever.
func SubscribeJSON[T any](
	ctx context.Context,
	client ClientAPI,
	destination, consumerGroup string,
	handler func(ctx context.Context, msg Message[T]) error,
	opts ...SubscribeOption,
) error {
	return client.Subscribe(ctx, destination, consumerGroup, func(ctx context.Context, raw RawMessage) error {
		var body T
		if err := json.Unmarshal(raw.Body, &body); err != nil {
			return fmt.Errorf("%w: invalid JSON body: %v", ErrPermanent, err)
		}
		return handler(ctx, Message[T]{RawMessage: raw, Body: body})
	}, opts...)
}

// BuildEnvelope constructs and client-side validates a canonical Protobuf Envelope.
func BuildEnvelope(ctx context.Context, source, destination, msgType string, body []byte, opts ...PublishOption) (*siroqv1.Envelope, error) {
	po := publishOpts{
		contentType: "application/octet-stream",
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&po)
		}
	}

	if !sourceRe.MatchString(source) {
		return nil, fmt.Errorf("%w: invalid source %q", ErrValidation, source)
	}
	if !typeRe.MatchString(msgType) {
		return nil, fmt.Errorf("%w: invalid message type %q", ErrValidation, msgType)
	}
	if err := gateway.ValidateDestination(destination, false); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrValidation, err)
	}
	if len(body) == 0 {
		return nil, fmt.Errorf("%w: body must not be empty", ErrValidation)
	}

	msgID := uuid.NewString()
	if id, err := uuid.NewV7(); err == nil {
		msgID = id.String()
	}

	corrID := po.correlationID
	if corrID == "" {
		corrID = CorrelationIDFromContext(ctx)
	}
	if corrID == "" {
		corrID = uuid.NewString()
	}

	tp := po.traceparent
	if tp == "" {
		tp = TraceparentFromContext(ctx)
	}
	if tp == "" {
		tp = NewTraceparent()
	}
	if !traceparentRe.MatchString(tp) {
		return nil, fmt.Errorf("%w: invalid W3C traceparent %q", ErrValidation, tp)
	}

	env := &siroqv1.Envelope{
		MessageId:      msgID,
		CorrelationId:  corrID,
		Source:         source,
		Type:           msgType,
		Destination:    gateway.NormalizeDestination(destination),
		ContentType:    po.contentType,
		Timestamp:      timestamppb.Now(),
		IdempotencyKey: po.idempotencyKey,
		Traceparent:    tp,
		Tracestate:     po.tracestate,
		TtlMs:          po.ttl.Milliseconds(),
		Tenant:         po.tenant,
		Priority:       int32(po.priority),
		Headers:        po.meta,
		Body:           body,
	}
	if err := gateway.ValidateEnvelope(env, gateway.ValidationOptions{}); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrValidation, err)
	}
	return env, nil
}

func protoToRawMessage(env *siroqv1.Envelope, attempt uint32) RawMessage {
	if env == nil {
		return RawMessage{Attempt: attempt}
	}
	var ts time.Time
	if env.Timestamp != nil {
		ts = env.Timestamp.AsTime().UTC()
	}
	headers := make(map[string]string, len(env.Headers))
	for k, v := range env.Headers {
		headers[k] = v
	}
	return RawMessage{
		MessageID:      env.MessageId,
		CorrelationID:  env.CorrelationId,
		Source:         env.Source,
		Type:           env.Type,
		Destination:    env.Destination,
		ContentType:    env.ContentType,
		Timestamp:      ts,
		IdempotencyKey: env.IdempotencyKey,
		Traceparent:    env.Traceparent,
		Tracestate:     env.Tracestate,
		Tenant:         env.Tenant,
		Priority:       int(env.Priority),
		Attempt:        attempt,
		Headers:        headers,
		Body:           append([]byte(nil), env.Body...),
		PayloadRef:     env.PayloadRef,
	}
}
