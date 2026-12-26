package audit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/store"
	"go.yaml.in/yaml/v3"
)

const (
	defaultConsumerName         = "siroq-auditor"
	defaultAuditBatchSize       = 100
	defaultAuditFlushInterval   = 200 * time.Millisecond
	defaultAuditPurgeInterval   = 1 * time.Hour
	defaultAuditRetentionDays   = 30
	defaultAuditNakDelay        = 1 * time.Second
	defaultAuditorDBTimeout     = 10 * time.Second
	defaultAuditorRetryWait     = 100 * time.Millisecond
)

// AuditorConfig configures the asynchronous JetStream-to-Store audit consumer and TTL purger.
type AuditorConfig struct {
	Store                store.Store
	Broker               *broker.Broker
	ConsumerName         string
	BatchSize            int
	FlushInterval        time.Duration
	PurgeInterval        time.Duration
	DefaultRetentionDays int
	NakDelay             time.Duration
	Logger               *slog.Logger
}

// Auditor consumes audit events from SIROQ_AUDIT, persists them in batches to
// store.Store, and runs periodic retention purges across store and Object Store.
type Auditor struct {
	cfg    AuditorConfig
	logger *slog.Logger

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewAuditor creates a validated Auditor with sensible defaults.
func NewAuditor(cfg AuditorConfig) (*Auditor, error) {
	if cfg.Store == nil {
		return nil, errors.New("auditor requires a non-nil store")
	}
	if cfg.Broker == nil {
		return nil, errors.New("auditor requires a non-nil broker")
	}
	if cfg.ConsumerName == "" {
		cfg.ConsumerName = defaultConsumerName
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultAuditBatchSize
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = defaultAuditFlushInterval
	}
	if cfg.PurgeInterval <= 0 {
		cfg.PurgeInterval = defaultAuditPurgeInterval
	}
	if cfg.DefaultRetentionDays <= 0 {
		cfg.DefaultRetentionDays = defaultAuditRetentionDays
	}
	if cfg.NakDelay <= 0 {
		cfg.NakDelay = defaultAuditNakDelay
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &Auditor{
		cfg:    cfg,
		logger: cfg.Logger.With("component", "auditor", "consumer", cfg.ConsumerName),
	}, nil
}

// Start creates or updates the durable pull consumer on SIROQ_AUDIT and launches
// the consume and periodic purge loops.
func (a *Auditor) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if a.started {
		return errors.New("auditor is already started")
	}

	js := a.cfg.Broker.JetStream()
	if js == nil {
		return errors.New("broker JetStream context is not initialized")
	}

	jsConsumer, err := js.CreateOrUpdateConsumer(ctx, broker.StreamAudit, jetstream.ConsumerConfig{
		Durable:       a.cfg.ConsumerName,
		FilterSubject: "siroq.audit.>",
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		return fmt.Errorf("creating durable consumer %s on %s: %w", a.cfg.ConsumerName, broker.StreamAudit, err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	a.cancel = cancel
	a.started = true

	a.wg.Add(2)
	go a.consumeLoop(runCtx, jsConsumer)
	go a.purgeLoop(runCtx)

	a.logger.Info("siroq auditor started",
		"batchSize", a.cfg.BatchSize,
		"flushInterval", a.cfg.FlushInterval,
		"purgeInterval", a.cfg.PurgeInterval,
		"defaultRetentionDays", a.cfg.DefaultRetentionDays,
	)
	return nil
}

// Stop signals the auditor loops to exit and waits for active work to finish
// or ctx to expire.
func (a *Auditor) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	a.mu.Lock()
	if !a.started {
		a.mu.Unlock()
		return nil
	}
	cancel := a.cancel
	a.cancel = nil
	a.started = false
	a.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	done := make(chan struct{})
	go func() {
		a.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		a.logger.Info("siroq auditor stopped")
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *Auditor) consumeLoop(ctx context.Context, jsConsumer jetstream.Consumer) {
	defer a.wg.Done()

	for ctx.Err() == nil {
		batch, err := jsConsumer.Fetch(a.cfg.BatchSize, jetstream.FetchMaxWait(a.cfg.FlushInterval))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			a.logger.Warn("audit consumer fetch failed", "error", err)
			if !sleepOrDone(ctx, defaultAuditorRetryWait) {
				return
			}
			continue
		}

		var (
			delivered []jetstream.Msg
			exchanges []store.AuditExchange
		)
		for msg := range batch.Messages() {
			var evt Event
			if uErr := json.Unmarshal(msg.Data(), &evt); uErr != nil {
				a.logger.Error("terminating malformed audit event",
					"subject", msg.Subject(),
					"error", uErr,
				)
				_ = msg.Term()
				continue
			}
			delivered = append(delivered, msg)
			exchanges = append(exchanges, evt.ToAuditExchange())
		}

		if batchErr := batch.Error(); batchErr != nil && len(delivered) == 0 {
			if ctx.Err() != nil {
				return
			}
			if !isIdleFetchErr(batchErr) {
				a.logger.Warn("audit batch error", "error", batchErr)
			}
			continue
		}

		if len(exchanges) == 0 {
			continue
		}

		dbCtx, dbCancel := context.WithTimeout(context.WithoutCancel(ctx), defaultAuditorDBTimeout)
		err = a.cfg.Store.InsertAuditBatch(dbCtx, exchanges)
		dbCancel()
		if err != nil {
			a.logger.Error("failed to insert audit batch; nak with delay",
				"count", len(exchanges),
				"nakDelay", a.cfg.NakDelay,
				"error", err,
			)
			for _, msg := range delivered {
				_ = msg.NakWithDelay(a.cfg.NakDelay)
			}
			continue
		}

		for _, msg := range delivered {
			if ackErr := msg.Ack(); ackErr != nil {
				a.logger.Warn("failed to ack audit message", "subject", msg.Subject(), "error", ackErr)
			}
		}
	}
}

func (a *Auditor) purgeLoop(ctx context.Context) {
	defer a.wg.Done()

	ticker := time.NewTicker(a.cfg.PurgeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			res, err := a.RunPurgeOnce(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				a.logger.Warn("scheduled audit purge failed", "error", err)
				continue
			}
			if res.DeletedExchanges > 0 || len(res.DeletedPayloadRefs) > 0 {
				a.logger.Info("scheduled audit purge completed",
					"deletedExchanges", res.DeletedExchanges,
					"deletedPayloadRefs", len(res.DeletedPayloadRefs),
				)
			}
		}
	}
}

// RunPurgeOnce enforces per-mediation audit.retentionDays and global default
// retention, then removes orphaned Claim-Check payloads from siroq_payloads.
func (a *Auditor) RunPurgeOnce(ctx context.Context) (*store.PurgeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	now := time.Now().UTC()

	mediations, err := a.cfg.Store.ListMediations(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing mediations for audit purge: %w", err)
	}

	type customRetention struct {
		name string
		days int
	}
	var (
		customs          []customRetention
		nonCustomNames   []string
		maxCustomDays    int
		totalDeleted     int64
		refSet           = make(map[string]struct{})
	)

	collectResult := func(r *store.PurgeResult) {
		if r == nil {
			return
		}
		totalDeleted += r.DeletedExchanges
		for _, ref := range r.DeletedPayloadRefs {
			if ref != "" {
				refSet[ref] = struct{}{}
			}
		}
	}

	for _, m := range mediations {
		if m.ActiveVersion == "" {
			nonCustomNames = append(nonCustomNames, m.Name)
			continue
		}
		ver, err := a.cfg.Store.GetMediationVersion(ctx, m.Name, m.ActiveVersion)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				nonCustomNames = append(nonCustomNames, m.Name)
				continue
			}
			return nil, fmt.Errorf("loading active version %s@%s for audit purge: %w", m.Name, m.ActiveVersion, err)
		}

		var manifest bundle.Manifest
		if err := yaml.Unmarshal([]byte(ver.ManifestYAML), &manifest); err != nil {
			a.logger.Warn("ignoring invalid manifest YAML during audit purge",
				"mediation", m.Name,
				"version", m.ActiveVersion,
				"error", err,
			)
			nonCustomNames = append(nonCustomNames, m.Name)
			continue
		}

		days := manifest.Spec.Audit.RetentionDays
		if days > 0 {
			customs = append(customs, customRetention{name: m.Name, days: days})
			if days > maxCustomDays {
				maxCustomDays = days
			}
		} else {
			nonCustomNames = append(nonCustomNames, m.Name)
		}
	}

	for _, c := range customs {
		cutoff := now.AddDate(0, 0, -c.days)
		res, err := a.cfg.Store.PurgeAuditBefore(ctx, cutoff, c.name)
		if err != nil {
			return nil, fmt.Errorf("purging audit for mediation %s: %w", c.name, err)
		}
		collectResult(res)
	}

	maxRetention := a.cfg.DefaultRetentionDays
	if maxCustomDays > maxRetention {
		maxRetention = maxCustomDays
		defaultCutoff := now.AddDate(0, 0, -a.cfg.DefaultRetentionDays)
		for _, name := range nonCustomNames {
			res, err := a.cfg.Store.PurgeAuditBefore(ctx, defaultCutoff, name)
			if err != nil {
				return nil, fmt.Errorf("purging audit for mediation %s at default retention: %w", name, err)
			}
			collectResult(res)
		}
	}

	globalCutoff := now.AddDate(0, 0, -maxRetention)
	globalRes, err := a.cfg.Store.PurgeAuditBefore(ctx, globalCutoff, "")
	if err != nil {
		return nil, fmt.Errorf("running global audit purge: %w", err)
	}
	collectResult(globalRes)

	var refs []string
	if len(refSet) > 0 {
		refs = make([]string, 0, len(refSet))
		for ref := range refSet {
			refs = append(refs, ref)
		}
		sort.Strings(refs)

		for _, ref := range refs {
			if delErr := a.cfg.Broker.DeletePayload(ctx, ref); delErr != nil {
				a.logger.Warn("failed to delete orphaned audit payload", "ref", ref, "error", delErr)
			}
		}
	}

	return &store.PurgeResult{
		DeletedExchanges:   totalDeleted,
		DeletedPayloadRefs: refs,
	}, nil
}

func isIdleFetchErr(err error) bool {
	return errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, jetstream.ErrNoHeartbeat)
}

func sleepOrDone(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
