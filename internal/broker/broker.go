package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Options configures either an embedded NATS JetStream server or a remote connection.
type Options struct {
	// Embedded enables an in-process nats-server with JetStream enabled.
	Embedded bool
	// StoreDir is the JetStream storage directory when Embedded is true.
	StoreDir string
	// Host is the bind address for the embedded server (default "127.0.0.1").
	Host string
	// Port is the TCP port for the embedded server (default 4222; -1 for random free port).
	Port int
	// URL is used when Embedded is false (e.g. "nats://127.0.0.1:4222").
	URL string
	// Token is an optional NATS authentication token.
	Token string
	// LockTTL overrides the TTL of the siroq_locks KV bucket (default 15s).
	LockTTL time.Duration
	// Logger receives operational logs.
	Logger *slog.Logger
}

// Broker manages the NATS connection, optional embedded server, and Siroq's
// JetStream streams, KV buckets, and Object Store.
type Broker struct {
	logger   *slog.Logger
	server   *natsserver.Server
	conn     *nats.Conn
	js       jetstream.JetStream
	bundles  jetstream.KeyValue
	config   jetstream.KeyValue
	engines  jetstream.KeyValue
	locks    jetstream.KeyValue
	payloads jetstream.ObjectStore

	closeOnce sync.Once
}

// Open starts the embedded NATS server (if configured), connects the client,
// and ensures all required JetStream streams, KV buckets and Object Stores exist.
func Open(ctx context.Context, opts Options) (*Broker, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	b := &Broker{logger: logger}

	var clientURL string
	if opts.Embedded {
		srv, err := startEmbeddedServer(opts)
		if err != nil {
			return nil, err
		}
		b.server = srv
		clientURL = srv.ClientURL()
		logger.Info("embedded NATS JetStream started", "url", clientURL, "storeDir", opts.StoreDir)
	} else {
		clientURL = opts.URL
		if clientURL == "" {
			clientURL = nats.DefaultURL
		}
	}

	natsOpts := []nats.Option{
		nats.Name("siroq"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(500 * time.Millisecond),
	}
	if opts.Token != "" {
		natsOpts = append(natsOpts, nats.Token(opts.Token))
	}

	nc, err := nats.Connect(clientURL, natsOpts...)
	if err != nil {
		b.Close()
		return nil, fmt.Errorf("connecting to NATS at %s: %w", clientURL, err)
	}
	b.conn = nc

	js, err := jetstream.New(nc)
	if err != nil {
		b.Close()
		return nil, fmt.Errorf("initializing JetStream context: %w", err)
	}
	b.js = js

	if err := b.ensureTopology(ctx, opts.LockTTL); err != nil {
		b.Close()
		return nil, fmt.Errorf("ensuring JetStream topology: %w", err)
	}

	return b, nil
}

func startEmbeddedServer(opts Options) (*natsserver.Server, error) {
	host := opts.Host
	if host == "" {
		host = "127.0.0.1"
	}
	port := opts.Port
	if port == 0 {
		port = 4222
	}
	storeDir := opts.StoreDir
	if storeDir == "" {
		storeDir = filepath.Join("data", "nats")
	}
	if err := os.MkdirAll(storeDir, 0o750); err != nil {
		return nil, fmt.Errorf("creating NATS store dir %s: %w", storeDir, err)
	}

	serverOpts := &natsserver.Options{
		ServerName:    "siroq-embedded",
		Host:          host,
		Port:          port,
		JetStream:     true,
		StoreDir:      storeDir,
		MaxPayload:    32 << 20, // 32 MiB to accommodate mediation bundles
		NoSigs:        true,
		NoLog:         true,
		Authorization: opts.Token,
	}

	srv, err := natsserver.NewServer(serverOpts)
	if err != nil {
		return nil, fmt.Errorf("creating embedded NATS server: %w", err)
	}

	go srv.Start()

	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		return nil, errors.New("embedded NATS server failed to become ready in time")
	}
	return srv, nil
}

func (b *Broker) ensureTopology(ctx context.Context, lockTTL time.Duration) error {
	streams := []jetstream.StreamConfig{
		{
			Name:      StreamMessages,
			Subjects:  []string{"siroq.msg.>"},
			Retention: jetstream.LimitsPolicy,
			MaxAge:    7 * 24 * time.Hour,
			Storage:   jetstream.FileStorage,
		},
		{
			Name:      StreamDLQ,
			Subjects:  []string{"siroq.dlq.>"},
			Retention: jetstream.LimitsPolicy,
			MaxAge:    30 * 24 * time.Hour,
			Storage:   jetstream.FileStorage,
		},
		{
			Name:      StreamAudit,
			Subjects:  []string{"siroq.audit.>"},
			Retention: jetstream.LimitsPolicy,
			MaxAge:    7 * 24 * time.Hour,
			Storage:   jetstream.FileStorage,
		},
		{
			Name:      StreamEvents,
			Subjects:  []string{"siroq.sys.events.>"},
			Retention: jetstream.LimitsPolicy,
			MaxAge:    24 * time.Hour,
			Storage:   jetstream.FileStorage,
		},
	}

	for _, sc := range streams {
		if _, err := b.js.CreateOrUpdateStream(ctx, sc); err != nil {
			return fmt.Errorf("provisioning stream %s: %w", sc.Name, err)
		}
	}

	var err error
	if b.bundles, err = b.js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:       KVBundles,
		Description:  "Active Siroq mediation bundles",
		History:      5,
		Storage:      jetstream.FileStorage,
		MaxValueSize: 32 << 20,
	}); err != nil {
		return fmt.Errorf("provisioning KV %s: %w", KVBundles, err)
	}

	if b.config, err = b.js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      KVConfig,
		Description: "Siroq properties and encrypted secrets",
		History:     5,
		Storage:     jetstream.FileStorage,
	}); err != nil {
		return fmt.Errorf("provisioning KV %s: %w", KVConfig, err)
	}

	if b.engines, err = b.js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      KVEngines,
		Description: "Live Siroq engine heartbeats",
		TTL:         20 * time.Second,
		Storage:     jetstream.FileStorage,
	}); err != nil {
		return fmt.Errorf("provisioning KV %s: %w", KVEngines, err)
	}

	if lockTTL <= 0 {
		lockTTL = 15 * time.Second
	}
	if b.locks, err = b.js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      KVLocks,
		Description: "Distributed leases for singleton routes",
		TTL:         lockTTL,
		Storage:     jetstream.FileStorage,
	}); err != nil {
		return fmt.Errorf("provisioning KV %s: %w", KVLocks, err)
	}

	if b.payloads, err = b.js.CreateOrUpdateObjectStore(ctx, jetstream.ObjectStoreConfig{
		Bucket:      ObjPayloads,
		Description: "Externalized large payloads (Claim Check)",
		Storage:     jetstream.FileStorage,
	}); err != nil {
		return fmt.Errorf("provisioning ObjectStore %s: %w", ObjPayloads, err)
	}

	return nil
}

// ClientURL returns the connected NATS URL.
func (b *Broker) ClientURL() string {
	if b.conn == nil {
		return ""
	}
	return b.conn.ConnectedUrl()
}

// Conn returns the underlying NATS connection.
func (b *Broker) Conn() *nats.Conn { return b.conn }

// JetStream returns the JetStream interface.
func (b *Broker) JetStream() jetstream.JetStream { return b.js }

// BundlesKV returns the KV bucket holding desired mediation bundle deployments.
func (b *Broker) BundlesKV() jetstream.KeyValue { return b.bundles }

// ConfigKV returns the KV bucket holding configuration and encrypted secrets.
func (b *Broker) ConfigKV() jetstream.KeyValue { return b.config }

// EnginesKV returns the KV bucket holding engine heartbeats.
func (b *Broker) EnginesKV() jetstream.KeyValue { return b.engines }

// LocksKV returns the KV bucket for singleton distributed locks.
func (b *Broker) LocksKV() jetstream.KeyValue { return b.locks }

// PayloadsStore returns the JetStream Object Store for large payloads.
func (b *Broker) PayloadsStore() jetstream.ObjectStore { return b.payloads }

// BundleKey formats the KV key for a mediation deployment.
func BundleKey(targetGroup, mediationName string) string {
	return targetGroup + "." + mediationName
}

// ConfigKey formats a NATS KV-safe key for a scoped configuration entry.
func ConfigKey(scope, key string) string {
	safeKey := strings.ReplaceAll(key, ".", "__")
	return scope + "." + safeKey
}

// PutBundleDeployment publishes a desired mediation deployment state to NATS KV.
func (b *Broker) PutBundleDeployment(ctx context.Context, dep BundleDeployment) error {
	raw, err := json.Marshal(dep)
	if err != nil {
		return fmt.Errorf("marshaling bundle deployment %s: %w", dep.MediationName, err)
	}
	key := BundleKey(dep.TargetGroup, dep.MediationName)
	if _, err := b.bundles.Put(ctx, key, raw); err != nil {
		return fmt.Errorf("writing bundle deployment %s to KV: %w", key, err)
	}
	return nil
}

// DeleteBundleDeployment removes a mediation deployment from NATS KV.
func (b *Broker) DeleteBundleDeployment(ctx context.Context, targetGroup, mediationName string) error {
	key := BundleKey(targetGroup, mediationName)
	if err := b.bundles.Delete(ctx, key); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return fmt.Errorf("deleting bundle deployment %s from KV: %w", key, err)
	}
	return nil
}

// PutConfigRecord publishes a configuration entry to NATS KV.
func (b *Broker) PutConfigRecord(ctx context.Context, rec ConfigRecord) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshaling config record %s/%s: %w", rec.Scope, rec.Key, err)
	}
	key := ConfigKey(rec.Scope, rec.Key)
	if _, err := b.config.Put(ctx, key, raw); err != nil {
		return fmt.Errorf("writing config record %s to KV: %w", key, err)
	}
	return nil
}

// DeleteConfigRecord deletes a configuration entry from NATS KV.
func (b *Broker) DeleteConfigRecord(ctx context.Context, scope, key string) error {
	kvKey := ConfigKey(scope, key)
	if err := b.config.Delete(ctx, kvKey); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return fmt.Errorf("deleting config record %s from KV: %w", kvKey, err)
	}
	return nil
}

// PutEngineStatus writes a live heartbeat for an engine instance.
func (b *Broker) PutEngineStatus(ctx context.Context, status EngineStatus) error {
	raw, err := json.Marshal(status)
	if err != nil {
		return fmt.Errorf("marshaling engine status %s: %w", status.EngineID, err)
	}
	if _, err := b.engines.Put(ctx, status.EngineID, raw); err != nil {
		return fmt.Errorf("writing engine status %s: %w", status.EngineID, err)
	}
	return nil
}

// ListEngineStatuses returns all currently active engine heartbeats from NATS KV.
func (b *Broker) ListEngineStatuses(ctx context.Context) ([]EngineStatus, error) {
	keys, err := b.engines.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return []EngineStatus{}, nil
		}
		return nil, fmt.Errorf("listing engine keys: %w", err)
	}

	statuses := make([]EngineStatus, 0, len(keys))
	for _, k := range keys {
		entry, err := b.engines.Get(ctx, k)
		if err != nil {
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				continue
			}
			return nil, fmt.Errorf("reading engine status %s: %w", k, err)
		}
		var st EngineStatus
		if err := json.Unmarshal(entry.Value(), &st); err != nil {
			continue
		}
		statuses = append(statuses, st)
	}
	return statuses, nil
}

// PutPayload stores an externalized payload in the siroq_payloads Object Store.
func (b *Broker) PutPayload(ctx context.Context, key string, data []byte) error {
	if b == nil || b.payloads == nil {
		return errors.New("broker payloads object store is not initialized")
	}
	if _, err := b.payloads.PutBytes(ctx, key, data); err != nil {
		return fmt.Errorf("storing payload %s: %w", key, err)
	}
	return nil
}

// GetPayload retrieves an externalized payload from the siroq_payloads Object Store.
// Returns ErrNotFound if the key does not exist.
func (b *Broker) GetPayload(ctx context.Context, key string) ([]byte, error) {
	if b == nil || b.payloads == nil {
		return nil, errors.New("broker payloads object store is not initialized")
	}
	data, err := b.payloads.GetBytes(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrObjectNotFound) {
			return nil, fmt.Errorf("%w: payload %s", ErrNotFound, key)
		}
		return nil, fmt.Errorf("loading payload %s: %w", key, err)
	}
	return data, nil
}

// DeletePayload removes an externalized payload from the siroq_payloads Object Store.
// Missing objects are ignored.
func (b *Broker) DeletePayload(ctx context.Context, key string) error {
	if b == nil || b.payloads == nil {
		return errors.New("broker payloads object store is not initialized")
	}
	if err := b.payloads.Delete(ctx, key); err != nil && !errors.Is(err, jetstream.ErrObjectNotFound) {
		return fmt.Errorf("deleting payload %s: %w", key, err)
	}
	return nil
}

// PublishDLQ publishes a message directly into the SIROQ_DLQ JetStream stream.
func (b *Broker) PublishDLQ(ctx context.Context, subject string, headers nats.Header, body []byte) error {
	if b == nil || b.js == nil {
		return errors.New("broker JetStream context is not initialized")
	}
	msg := &nats.Msg{
		Subject: subject,
		Header:  headers,
		Data:    body,
	}
	if _, err := b.js.PublishMsg(ctx, msg, jetstream.WithExpectStream(StreamDLQ)); err != nil {
		return fmt.Errorf("publishing DLQ message to %s: %w", subject, err)
	}
	return nil
}

// RequestReplay sends a ReplayCommand RPC to any engine serving the target group.
func (b *Broker) RequestReplay(ctx context.Context, targetGroup string, cmd ReplayCommand) (*ReplayResult, error) {
	return b.requestReplay(ctx, GroupReplaySubject(targetGroup), cmd)
}

// RequestEngineReplay sends a ReplayCommand RPC to a specific engine instance.
func (b *Broker) RequestEngineReplay(ctx context.Context, engineID string, cmd ReplayCommand) (*ReplayResult, error) {
	return b.requestReplay(ctx, EngineReplaySubject(engineID), cmd)
}

func (b *Broker) requestReplay(ctx context.Context, subject string, cmd ReplayCommand) (*ReplayResult, error) {
	if b == nil || b.conn == nil {
		return nil, errors.New("broker NATS connection is not initialized")
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return nil, fmt.Errorf("marshaling replay command: %w", err)
	}
	resp, err := b.conn.RequestWithContext(ctx, subject, raw)
	if err != nil {
		return nil, fmt.Errorf("requesting replay on %s: %w", subject, err)
	}
	var res ReplayResult
	if err := json.Unmarshal(resp.Data, &res); err != nil {
		return nil, fmt.Errorf("decoding replay result from %s: %w", subject, err)
	}
	return &res, nil
}

const (
	defaultDLQListLimit = 50
	maxDLQListLimit     = 1000
)

// ListDLQMessages inspects messages in SIROQ_DLQ ordered newest-first.
// Optional NATS subject patterns (including '*' and '>') filter results.
func (b *Broker) ListDLQMessages(ctx context.Context, subject string, limit int) ([]DLQMessage, error) {
	if b == nil || b.js == nil {
		return nil, errors.New("broker JetStream context is not initialized")
	}
	if limit <= 0 {
		limit = defaultDLQListLimit
	}
	if limit > maxDLQListLimit {
		limit = maxDLQListLimit
	}

	stream, err := b.js.Stream(ctx, StreamDLQ)
	if err != nil {
		return nil, fmt.Errorf("opening DLQ stream %s: %w", StreamDLQ, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading DLQ stream info: %w", err)
	}
	if info.State.Msgs == 0 || info.State.LastSeq == 0 || info.State.LastSeq < info.State.FirstSeq {
		return []DLQMessage{}, nil
	}

	capHint := limit
	if int(info.State.Msgs) < capHint {
		capHint = int(info.State.Msgs)
	}
	out := make([]DLQMessage, 0, capHint)

	for seq := info.State.LastSeq; seq >= info.State.FirstSeq && len(out) < limit; seq-- {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := stream.GetMsg(ctx, seq)
		if err != nil {
			if isJSMsgNotFound(err) {
				if seq == 0 {
					break
				}
				continue
			}
			return nil, fmt.Errorf("reading DLQ message %d: %w", seq, err)
		}
		if subject == "" || matchNATSSubject(subject, raw.Subject) {
			out = append(out, rawToDLQMessage(raw))
		}
		if seq == 0 {
			break
		}
	}
	return out, nil
}

// GetDLQMessage retrieves a single message from SIROQ_DLQ by stream sequence.
// Returns ErrNotFound if no message exists at seq.
func (b *Broker) GetDLQMessage(ctx context.Context, seq uint64) (*DLQMessage, error) {
	if b == nil || b.js == nil {
		return nil, errors.New("broker JetStream context is not initialized")
	}
	stream, err := b.js.Stream(ctx, StreamDLQ)
	if err != nil {
		return nil, fmt.Errorf("opening DLQ stream %s: %w", StreamDLQ, err)
	}
	raw, err := stream.GetMsg(ctx, seq)
	if err != nil {
		if isJSMsgNotFound(err) {
			return nil, fmt.Errorf("%w: dlq sequence %d", ErrNotFound, seq)
		}
		return nil, fmt.Errorf("reading DLQ message %d: %w", seq, err)
	}
	msg := rawToDLQMessage(raw)
	return &msg, nil
}

// DeleteDLQMessage deletes a single message from SIROQ_DLQ by stream sequence.
// Returns ErrNotFound if no message exists at seq.
func (b *Broker) DeleteDLQMessage(ctx context.Context, seq uint64) error {
	if b == nil || b.js == nil {
		return errors.New("broker JetStream context is not initialized")
	}
	stream, err := b.js.Stream(ctx, StreamDLQ)
	if err != nil {
		return fmt.Errorf("opening DLQ stream %s: %w", StreamDLQ, err)
	}
	if err := stream.DeleteMsg(ctx, seq); err != nil {
		if isJSMsgNotFound(err) {
			return fmt.Errorf("%w: dlq sequence %d", ErrNotFound, seq)
		}
		return fmt.Errorf("deleting DLQ message %d: %w", seq, err)
	}
	return nil
}

func isJSMsgNotFound(err error) bool {
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return true
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) && (apiErr.ErrorCode == jetstream.JSErrCodeMessageNotFound || apiErr.ErrorCode == 10043 || apiErr.ErrorCode == 10057) {
		return true
	}
	if errors.Is(err, jetstream.ErrMsgDeleteUnsuccessful) {
		msg := strings.ToLower(err.Error())
		return strings.Contains(msg, "err_code=10043") ||
			strings.Contains(msg, "err_code=10057") ||
			strings.Contains(msg, "not found") ||
			strings.Contains(msg, "stream store eof")
	}
	return false
}

// PurgeDLQ removes all messages from SIROQ_DLQ, or only messages matching subject when non-empty.
func (b *Broker) PurgeDLQ(ctx context.Context, subject string) error {
	if b == nil || b.js == nil {
		return errors.New("broker JetStream context is not initialized")
	}
	stream, err := b.js.Stream(ctx, StreamDLQ)
	if err != nil {
		return fmt.Errorf("opening DLQ stream %s: %w", StreamDLQ, err)
	}
	if subject == "" {
		if err := stream.Purge(ctx); err != nil {
			return fmt.Errorf("purging DLQ stream %s: %w", StreamDLQ, err)
		}
		return nil
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeSubject(subject)); err != nil {
		return fmt.Errorf("purging DLQ stream %s for subject %s: %w", StreamDLQ, subject, err)
	}
	return nil
}

// ListStreams returns live JetStream statistics for Siroq's core streams.
func (b *Broker) ListStreams(ctx context.Context) ([]StreamInfo, error) {
	if b == nil || b.js == nil {
		return nil, errors.New("broker JetStream context is not initialized")
	}
	names := []string{StreamMessages, StreamDLQ, StreamAudit, StreamEvents}
	out := make([]StreamInfo, 0, len(names))
	for _, name := range names {
		stream, err := b.js.Stream(ctx, name)
		if err != nil {
			continue
		}
		info, err := stream.Info(ctx)
		if err != nil {
			return nil, fmt.Errorf("reading stream info %s: %w", name, err)
		}
		out = append(out, StreamInfo{
			Name:      info.Config.Name,
			Subjects:  append([]string(nil), info.Config.Subjects...),
			Messages:  info.State.Msgs,
			Bytes:     info.State.Bytes,
			FirstSeq:  info.State.FirstSeq,
			LastSeq:   info.State.LastSeq,
			Consumers: info.State.Consumers,
			FirstTime: info.State.FirstTime.UTC(),
			LastTime:  info.State.LastTime.UTC(),
		})
	}
	return out, nil
}

// ListStreamMessages inspects recent messages from any Siroq JetStream stream (newest-first).
func (b *Broker) ListStreamMessages(ctx context.Context, streamName, subject string, limit int) ([]DLQMessage, error) {
	if b == nil || b.js == nil {
		return nil, errors.New("broker JetStream context is not initialized")
	}
	if limit <= 0 {
		limit = defaultDLQListLimit
	}
	if limit > maxDLQListLimit {
		limit = maxDLQListLimit
	}
	stream, err := b.js.Stream(ctx, streamName)
	if err != nil {
		return nil, fmt.Errorf("opening stream %s: %w", streamName, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading stream info %s: %w", streamName, err)
	}
	if info.State.Msgs == 0 || info.State.LastSeq == 0 || info.State.LastSeq < info.State.FirstSeq {
		return []DLQMessage{}, nil
	}

	out := make([]DLQMessage, 0, min(limit, int(info.State.Msgs)))
	for seq := info.State.LastSeq; seq >= info.State.FirstSeq && len(out) < limit; seq-- {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := stream.GetMsg(ctx, seq)
		if err != nil {
			if isJSMsgNotFound(err) {
				if seq == 0 {
					break
				}
				continue
			}
			return nil, fmt.Errorf("reading message %d from %s: %w", seq, streamName, err)
		}
		if subject == "" || matchNATSSubject(subject, raw.Subject) {
			out = append(out, rawToDLQMessage(raw))
		}
		if seq == 0 {
			break
		}
	}
	return out, nil
}

func rawToDLQMessage(raw *jetstream.RawStreamMsg) DLQMessage {
	msg := DLQMessage{
		Sequence:  raw.Sequence,
		Subject:   raw.Subject,
		Timestamp: raw.Time.UTC(),
		Body:      append([]byte(nil), raw.Data...),
		BodySize:  len(raw.Data),
	}
	if len(raw.Header) > 0 {
		headers := make(map[string]string, len(raw.Header))
		for k, vals := range raw.Header {
			if len(vals) > 0 {
				headers[k] = vals[0]
			}
		}
		if len(headers) > 0 {
			msg.Headers = headers
		}
		msg.MediationName = headerGetCI(raw.Header, "X-Siroq-Mediation")
		msg.RouteID = headerGetCI(raw.Header, "X-Siroq-Route-Id")
		msg.ExchangeID = headerGetCI(raw.Header, "X-Siroq-Exchange-Id")
		msg.CorrelationID = headerGetCI(raw.Header, "X-Siroq-Correlation-Id")
		msg.Error = headerGetCI(raw.Header, "X-DLQ-Error")
		if dc := headerGetCI(raw.Header, "X-DLQ-Delivery-Count"); dc != "" {
			if n, err := strconv.Atoi(dc); err == nil && n > 0 {
				msg.DeliveryCount = n
			}
		}
	}
	if (msg.MediationName == "" || msg.RouteID == "") && strings.HasPrefix(raw.Subject, "siroq.dlq.") {
		rest := strings.TrimPrefix(raw.Subject, "siroq.dlq.")
		parts := strings.SplitN(rest, ".", 2)
		if msg.MediationName == "" && parts[0] != "" {
			msg.MediationName = parts[0]
		}
		if msg.RouteID == "" && len(parts) == 2 && parts[1] != "" {
			msg.RouteID = parts[1]
		}
	}
	return msg
}

func headerGetCI(hdr nats.Header, key string) string {
	if len(hdr) == 0 {
		return ""
	}
	if vals := hdr[key]; len(vals) > 0 {
		return vals[0]
	}
	for k, vals := range hdr {
		if strings.EqualFold(k, key) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

func matchNATSSubject(pattern, subject string) bool {
	if pattern == "" {
		return true
	}
	patTokens := strings.Split(pattern, ".")
	subTokens := strings.Split(subject, ".")
	for i := 0; i < len(subTokens); i++ {
		if i >= len(patTokens) {
			return false
		}
		if patTokens[i] == ">" {
			return i == len(patTokens)-1
		}
		if patTokens[i] != "*" && patTokens[i] != subTokens[i] {
			return false
		}
	}
	return len(patTokens) == len(subTokens)
}

// Close shuts down the NATS client connection and embedded server (if started).
func (b *Broker) Close() {
	b.closeOnce.Do(func() {
		if b.conn != nil {
			_ = b.conn.Drain()
			b.conn.Close()
		}
		if b.server != nil {
			b.server.Shutdown()
			b.server.WaitForShutdown()
		}
	})
}
