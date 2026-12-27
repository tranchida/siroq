package gateway

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	siroqv1 "github.com/tranchida/siroq/gen/siroq/v1"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/observability"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// Config configures the Siroq gRPC + HTTP SDK Gateway.
type Config struct {
	Broker              *broker.Broker
	GRPCAddr            string
	Authenticator       *Authenticator
	MaxPayloadBytes     int
	ClaimCheckThreshold int
	RequestTimeout      time.Duration
	TLSCertFile         string
	TLSKeyFile          string
	TLSClientCAFile     string
	Metrics             *observability.Metrics
	Logger              *slog.Logger
}

// Server exposes GatewayService over gRPC and backs the HTTP/JSON fallback endpoints.
type Server struct {
	siroqv1.UnimplementedGatewayServiceServer

	cfg        Config
	broker     *broker.Broker
	auth       *Authenticator
	logger     *slog.Logger
	grpcServer *grpc.Server
	listener   net.Listener
	kvWatcher  jetstream.KeyWatcher
	cancel     context.CancelFunc
}

// NewServer constructs a Gateway Server.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Broker == nil {
		return nil, errors.New("gateway requires a non-nil broker")
	}
	if cfg.MaxPayloadBytes <= 0 {
		cfg.MaxPayloadBytes = DefaultMaxPayloadBytes
	}
	if cfg.ClaimCheckThreshold <= 0 {
		cfg.ClaimCheckThreshold = DefaultClaimCheckThreshold
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 30 * time.Second
	}
	if cfg.Authenticator == nil {
		cfg.Authenticator = NewAuthenticator(AuthOptions{AllowAnonymous: true})
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &Server{
		cfg:    cfg,
		broker: cfg.Broker,
		auth:   cfg.Authenticator,
		logger: cfg.Logger.With("component", "gateway"),
	}, nil
}

// Authenticator returns the server's Authenticator (useful for adding dynamic keys in tests/runtime).
func (s *Server) Authenticator() *Authenticator { return s.auth }

// Addr returns the bound gRPC listen address after Start.
func (s *Server) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// Start opens the gRPC TCP listener, starts KV key policy sync, and begins serving GatewayService.
func (s *Server) Start(ctx context.Context) error {
	addr := s.cfg.GRPCAddr
	if addr == "" {
		addr = "127.0.0.1:9443"
	}

	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel

	if kv := s.broker.ConfigKV(); kv != nil {
		kw, err := s.auth.SyncFromKV(runCtx, kv)
		if err != nil {
			s.logger.Warn("failed watching SDK API keys in NATS KV", "error", err)
		} else {
			s.kvWatcher = kw
		}
	}

	var grpcOpts []grpc.ServerOption
	grpcOpts = append(grpcOpts,
		grpc.MaxRecvMsgSize(s.cfg.MaxPayloadBytes+(1<<20)),
		grpc.MaxSendMsgSize(s.cfg.MaxPayloadBytes+(1<<20)),
	)

	if s.cfg.TLSCertFile != "" && s.cfg.TLSKeyFile != "" {
		tlsCfg, err := buildServerTLSConfig(s.cfg.TLSCertFile, s.cfg.TLSKeyFile, s.cfg.TLSClientCAFile)
		if err != nil {
			cancel()
			return fmt.Errorf("configuring gateway TLS: %w", err)
		}
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		cancel()
		return fmt.Errorf("gateway listening on %s: %w", addr, err)
	}
	s.listener = ln

	gs := grpc.NewServer(grpcOpts...)
	siroqv1.RegisterGatewayServiceServer(gs, s)
	s.grpcServer = gs

	go func() {
		if err := gs.Serve(ln); err != nil {
			s.logger.Error("gRPC gateway exited unexpectedly", "error", err)
		}
	}()

	s.logger.Info("siroq gRPC gateway ready", "addr", ln.Addr().String(), "tls", s.cfg.TLSCertFile != "")
	return nil
}

// Stop gracefully shuts down the gRPC server and KV key watcher.
func (s *Server) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
	if s.kvWatcher != nil {
		_ = s.kvWatcher.Stop()
	}
	if s.grpcServer != nil {
		done := make(chan struct{})
		go func() {
			s.grpcServer.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			s.grpcServer.Stop()
		}
	}
}

// Publish implements siroqv1.GatewayServiceServer.
func (s *Server) Publish(ctx context.Context, env *siroqv1.Envelope) (*siroqv1.PublishAck, error) {
	principal, err := s.auth.AuthenticateGRPC(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, err.Error())
	}
	return s.publishEnvelope(ctx, principal, env)
}

// Request implements siroqv1.GatewayServiceServer (synchronous Request-Reply over NATS Core).
func (s *Server) Request(ctx context.Context, env *siroqv1.Envelope) (*siroqv1.Envelope, error) {
	principal, err := s.auth.AuthenticateGRPC(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, err.Error())
	}
	return s.requestEnvelope(ctx, principal, env)
}

// Subscribe implements siroqv1.GatewayServiceServer (durable JetStream streaming consumer + Ack/Nack/DLQ).
func (s *Server) Subscribe(stream siroqv1.GatewayService_SubscribeServer) error {
	ctx := stream.Context()
	principal, err := s.auth.AuthenticateGRPC(ctx)
	if err != nil {
		return status.Error(codes.Unauthenticated, err.Error())
	}

	first, err := stream.Recv()
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "failed reading subscribe start frame: %v", err)
	}
	if !first.GetStart() {
		return status.Error(codes.InvalidArgument, "first subscribe frame must set control.start = true")
	}
	if err := ValidateDestination(first.GetDestination(), true); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	consumerGroup := strings.TrimSpace(first.GetConsumerGroup())
	if consumerGroup == "" {
		return status.Error(codes.InvalidArgument, "consumer_group is required")
	}
	dest := NormalizeDestination(first.GetDestination())
	if !principal.CanSubscribe(dest) {
		return status.Errorf(codes.PermissionDenied, "not authorized to subscribe to destination %q", dest)
	}

	maxInFlight := int(first.GetMaxInFlight())
	if maxInFlight <= 0 {
		maxInFlight = 32
	}
	if maxInFlight > 1000 {
		maxInFlight = 1000
	}

	subject := DestinationToSubject(dest)
	durableName := sanitizeDurableName("siroq_sdk_" + consumerGroup + "_" + dest)

	consumer, err := s.broker.JetStream().CreateOrUpdateConsumer(ctx, broker.StreamMessages, jetstream.ConsumerConfig{
		Durable:       durableName,
		FilterSubject: subject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		MaxAckPending: maxInFlight,
	})
	if err != nil {
		return status.Errorf(codes.Internal, "provisioning durable consumer %s: %v", durableName, err)
	}

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		inflightMu sync.Mutex
		inflight   = make(map[string]jetstream.Msg)
		sendMu     sync.Mutex
	)

	// Release any unsettled messages when the client disconnects.
	defer func() {
		inflightMu.Lock()
		for id, msg := range inflight {
			_ = msg.Nak()
			delete(inflight, id)
		}
		inflightMu.Unlock()
	}()

	// Receive Ack/Nack control frames from client concurrently.
	ctrlErrCh := make(chan error, 1)
	go func() {
		for {
			req, err := stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) || subCtx.Err() != nil {
					ctrlErrCh <- nil
				} else {
					ctrlErrCh <- err
				}
				cancel()
				return
			}

			switch ctrl := req.Control.(type) {
			case *siroqv1.SubscribeRequest_Ack:
				if ctrl.Ack == nil {
					continue
				}
				inflightMu.Lock()
				msg, ok := inflight[ctrl.Ack.DeliveryId]
				if ok {
					delete(inflight, ctrl.Ack.DeliveryId)
				}
				inflightMu.Unlock()
				if ok {
					if err := msg.Ack(); err != nil {
						s.logger.Warn("gateway ack failed", "deliveryId", ctrl.Ack.DeliveryId, "error", err)
					}
				}

			case *siroqv1.SubscribeRequest_Nack:
				if ctrl.Nack == nil {
					continue
				}
				inflightMu.Lock()
				msg, ok := inflight[ctrl.Nack.DeliveryId]
				if ok {
					delete(inflight, ctrl.Nack.DeliveryId)
				}
				inflightMu.Unlock()
				if !ok {
					continue
				}
				if ctrl.Nack.Term {
					s.routeSubscribeDLQ(subCtx, dest, consumerGroup, msg, ctrl.Nack.Reason)
					if err := msg.TermWithReason(ctrl.Nack.Reason); err != nil {
						_ = msg.Term()
					}
				} else if ctrl.Nack.DelayMs > 0 {
					_ = msg.NakWithDelay(time.Duration(ctrl.Nack.DelayMs) * time.Millisecond)
				} else {
					_ = msg.Nak()
				}
			}
		}
	}()

	// Pull loop delivering JetStream messages to gRPC stream.
	for {
		if subCtx.Err() != nil {
			break
		}
		batch, err := consumer.Fetch(min(maxInFlight, 16), jetstream.FetchMaxWait(500*time.Millisecond))
		if err != nil {
			if subCtx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				break
			}
			continue
		}
		for msg := range batch.Messages() {
			if subCtx.Err() != nil {
				_ = msg.Nak()
				continue
			}

			env := NATSMessageToEnvelope(msg.Subject(), msg.Headers(), msg.Data())
			if len(env.Body) == 0 && env.PayloadRef != "" {
				if payload, pErr := s.broker.GetPayload(subCtx, env.PayloadRef); pErr == nil {
					env.Body = payload
				} else {
					s.logger.Warn("failed hydrating Claim-Check payload", "ref", env.PayloadRef, "error", pErr)
				}
			}

			deliveryID := uuid.NewString()
			var attempt uint32 = 1
			if meta, mErr := msg.Metadata(); mErr == nil && meta != nil && meta.NumDelivered > 0 {
				attempt = uint32(meta.NumDelivered)
			}

			inflightMu.Lock()
			inflight[deliveryID] = msg
			inflightMu.Unlock()

			sendMu.Lock()
			sendErr := stream.Send(&siroqv1.Delivery{
				DeliveryId: deliveryID,
				Attempt:    attempt,
				Envelope:   env,
			})
			sendMu.Unlock()

			if sendErr != nil {
				s.cfg.Metrics.RecordGatewayMessage("Subscribe", dest, "error")
				inflightMu.Lock()
				if _, stillThere := inflight[deliveryID]; stillThere {
					delete(inflight, deliveryID)
					_ = msg.Nak()
				}
				inflightMu.Unlock()
				cancel()
				return sendErr
			}
			s.cfg.Metrics.RecordGatewayMessage("Subscribe", dest, "ok")
		}
	}

	select {
	case err := <-ctrlErrCh:
		return err
	default:
		return nil
	}
}

func (s *Server) publishEnvelope(ctx context.Context, principal *Principal, env *siroqv1.Envelope) (*siroqv1.PublishAck, error) {
	if err := ValidateEnvelope(env, ValidationOptions{MaxPayloadBytes: s.cfg.MaxPayloadBytes}); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if !principal.CanUseSource(env.Source) {
		return nil, status.Errorf(codes.PermissionDenied, "API key is restricted to source %q (got %q)", principal.SourceApp, env.Source)
	}
	dest := NormalizeDestination(env.Destination)
	if !principal.CanPublish(dest) {
		return nil, status.Errorf(codes.PermissionDenied, "not authorized to publish to destination %q", dest)
	}

	body := env.Body
	payloadRef := env.PayloadRef
	if len(body) > s.cfg.ClaimCheckThreshold && payloadRef == "" {
		now := time.Now().UTC()
		ref := fmt.Sprintf("gateway/%04d/%02d/%s", now.Year(), now.Month(), env.MessageId)
		if err := s.broker.PutPayload(ctx, ref, body); err != nil {
			return nil, status.Errorf(codes.Internal, "storing Claim-Check payload: %v", err)
		}
		payloadRef = ref
		body = nil
	}

	wireEnv := &siroqv1.Envelope{
		MessageId:      env.MessageId,
		CorrelationId:  env.CorrelationId,
		Source:         env.Source,
		Type:           env.Type,
		Destination:    dest,
		ContentType:    env.ContentType,
		Timestamp:      env.Timestamp,
		IdempotencyKey: env.IdempotencyKey,
		Traceparent:    env.Traceparent,
		Tracestate:     env.Tracestate,
		TtlMs:          env.TtlMs,
		Tenant:         env.Tenant,
		Priority:       env.Priority,
		Headers:        env.Headers,
		PayloadRef:     payloadRef,
	}

	msg := &nats.Msg{
		Subject: DestinationToSubject(dest),
		Header:  EnvelopeToNATSHeaders(wireEnv),
		Data:    body,
	}

	var pubOpts []jetstream.PublishOpt
	pubOpts = append(pubOpts, jetstream.WithExpectStream(broker.StreamMessages))
	if env.IdempotencyKey != "" {
		pubOpts = append(pubOpts, jetstream.WithMsgID(env.IdempotencyKey))
	}

	ack, err := s.broker.JetStream().PublishMsg(ctx, msg, pubOpts...)
	if err != nil {
		s.cfg.Metrics.RecordGatewayMessage("Publish", dest, "error")
		return nil, status.Errorf(codes.Internal, "publishing to JetStream %s: %v", msg.Subject, err)
	}
	s.cfg.Metrics.RecordGatewayMessage("Publish", dest, "ok")

	return &siroqv1.PublishAck{
		MessageId: env.MessageId,
		Stream:    ack.Stream,
		Sequence:  ack.Sequence,
		Duplicate: ack.Duplicate,
	}, nil
}

func (s *Server) requestEnvelope(ctx context.Context, principal *Principal, env *siroqv1.Envelope) (*siroqv1.Envelope, error) {
	if err := ValidateEnvelope(env, ValidationOptions{MaxPayloadBytes: s.cfg.MaxPayloadBytes}); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if !principal.CanUseSource(env.Source) {
		return nil, status.Errorf(codes.PermissionDenied, "API key is restricted to source %q (got %q)", principal.SourceApp, env.Source)
	}
	dest := NormalizeDestination(env.Destination)
	if !principal.CanPublish(dest) {
		return nil, status.Errorf(codes.PermissionDenied, "not authorized to request destination %q", dest)
	}

	reqCtx := ctx
	var cancel context.CancelFunc
	if env.TtlMs > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, time.Duration(env.TtlMs)*time.Millisecond)
		defer cancel()
	} else if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		reqCtx, cancel = context.WithTimeout(ctx, s.cfg.RequestTimeout)
		defer cancel()
	}

	msg := &nats.Msg{
		Subject: RequestSubject(dest),
		Header:  EnvelopeToNATSHeaders(env),
		Data:    env.Body,
	}

	respMsg, err := s.broker.Conn().RequestMsgWithContext(reqCtx, msg)
	if err != nil {
		s.cfg.Metrics.RecordGatewayMessage("Request", dest, "error")
		if errors.Is(err, nats.ErrNoResponders) {
			return nil, status.Errorf(codes.Unavailable, "no responder listening on destination %q", dest)
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) {
			return nil, status.Errorf(codes.DeadlineExceeded, "request timed out on destination %q", dest)
		}
		return nil, status.Errorf(codes.Internal, "request to %s failed: %v", dest, err)
	}
	s.cfg.Metrics.RecordGatewayMessage("Request", dest, "ok")

	replyEnv := NATSMessageToEnvelope(dest, respMsg.Header, respMsg.Data)
	if replyEnv.MessageId == "" {
		replyEnv.MessageId = uuid.NewString()
	}
	if replyEnv.CorrelationId == "" {
		replyEnv.CorrelationId = env.CorrelationId
	}
	if replyEnv.Traceparent == "" {
		replyEnv.Traceparent = env.Traceparent
	}
	if replyEnv.Source == "" {
		replyEnv.Source = "siroq-responder"
	}
	if replyEnv.Type == "" {
		replyEnv.Type = env.Type + ".reply"
	}
	return replyEnv, nil
}

func (s *Server) routeSubscribeDLQ(ctx context.Context, dest, consumerGroup string, msg jetstream.Msg, reason string) {
	dlqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	hdr := make(nats.Header)
	for k, vals := range msg.Headers() {
		if len(vals) > 0 {
			hdr[k] = append([]string(nil), vals...)
		}
	}
	hdr["X-DLQ-Original-Subject"] = []string{msg.Subject()}
	hdr["X-Siroq-Consumer-Group"] = []string{consumerGroup}
	if reason != "" {
		hdr["X-DLQ-Error"] = []string{reason}
	}
	dlqSubject := broker.DLQSubject("gateway-"+consumerGroup, strings.ReplaceAll(dest, ".", "_"))
	if err := s.broker.PublishDLQ(dlqCtx, dlqSubject, hdr, msg.Data()); err != nil {
		s.logger.Error("failed publishing permanent SDK Nack to SIROQ_DLQ", "subject", dlqSubject, "error", err)
	}
}

func sanitizeDurableName(raw string) string {
	var sb strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			sb.WriteRune(r)
		} else {
			sb.WriteByte('_')
		}
	}
	out := sb.String()
	if len(out) > 120 {
		out = out[:120]
	}
	return out
}

func buildServerTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("loading TLS keypair: %w", err)
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
	}
	if clientCAFile != "" {
		caPEM, err := os.ReadFile(clientCAFile) // #nosec G304 -- operator-supplied CA path
		if err != nil {
			return nil, fmt.Errorf("reading client CA %s: %w", clientCAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("parsing client CA PEM %s", clientCAFile)
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.VerifyClientCertIfGiven
	}
	return cfg, nil
}
