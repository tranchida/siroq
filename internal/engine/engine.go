package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/tranchida/gocamel"
	camelNATS "github.com/tranchida/gocamel/components/nats"
	yamldsl "github.com/tranchida/gocamel/dsl/yaml"
	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/observability"
	"github.com/tranchida/siroq/internal/scripting"
	"go.yaml.in/yaml/v3"
)

const (
	// HeaderCorrelationID is propagated or generated on every exchange entering Siroq.
	HeaderCorrelationID = audit.HeaderCorrelationID
	// HeaderMediation identifies the owning mediation bundle on an exchange.
	HeaderMediation = audit.HeaderMediation
)

// Options configures a Siroq execution engine node.
type Options struct {
	EngineID          string
	Group             string
	Version           string
	WorkBaseDir       string
	Broker            *broker.Broker
	Seal              *crypto.Seal
	Policy            ComponentPolicy
	AuditMode          audit.PublishMode
	GracefulTimeout    time.Duration
	HeartbeatInterval  time.Duration
	LeaseRenewInterval time.Duration
	Metrics            *observability.Metrics
	Logger             *slog.Logger
}

type runningBundle struct {
	deployment broker.BundleDeployment
	camelCtx   *gocamel.CamelContext
	masker     *audit.Masker
	workDir    string
	routes     []string
	singleton  bool
	role       string // ACTIVE | LEADER | STANDBY
	elector    *leaderElector
	state      string // RUNNING | STANDBY | STOPPED | FAILED
	lastError  string
	updatedAt  time.Time
}

type configCache struct {
	mu      sync.RWMutex
	entries map[string]broker.ConfigRecord // "scope:key" -> record
}

func newConfigCache() *configCache {
	return &configCache{entries: map[string]broker.ConfigRecord{}}
}

func (c *configCache) Set(rec broker.ConfigRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[rec.Scope+":"+rec.Key] = rec
}

func (c *configCache) DeleteByKVKey(kvKey string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	parts := strings.SplitN(kvKey, ".", 2)
	if len(parts) != 2 {
		return
	}
	scope := parts[0]
	key := strings.ReplaceAll(parts[1], "__", ".")
	delete(c.entries, scope+":"+key)
}

func (c *configCache) Lookup(scope, key string) (broker.ConfigRecord, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	rec, ok := c.entries[scope+":"+key]
	return rec, ok
}

// Engine executes deployed YAML mediation bundles inside isolated gocamel.CamelContext
// instances, synchronized in real time via NATS KV with atomic hot-reload and rollback.
type Engine struct {
	opts      Options
	logger    *slog.Logger
	startedAt time.Time

	cfgCache *configCache
	auditPub *audit.Publisher

	replayMu        sync.RWMutex
	replayClosed    bool
	groupReplaySub  *nats.Subscription
	engineReplaySub *nats.Subscription

	mu      sync.RWMutex
	bundles map[string]*runningBundle // mediationName -> runningBundle

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New creates a new Siroq Engine instance.
func New(opts Options) (*Engine, error) {
	if opts.Broker == nil {
		return nil, errors.New("engine requires a non-nil broker")
	}
	if opts.EngineID == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "engine"
		}
		opts.EngineID = fmt.Sprintf("%s-%s", host, uuid.NewString()[:8])
	}
	if opts.Group == "" {
		opts.Group = "default"
	}
	if opts.Version == "" {
		opts.Version = "0.1.0-dev"
	}
	if opts.AuditMode == "" {
		opts.AuditMode = audit.ModeBestEffort
	}
	if opts.GracefulTimeout <= 0 {
		opts.GracefulTimeout = 10 * time.Second
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = 5 * time.Second
	}
	if opts.WorkBaseDir == "" {
		opts.WorkBaseDir = filepath.Join(os.TempDir(), "siroq-engine-"+opts.EngineID)
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &Engine{
		opts:      opts,
		logger:    logger.With("component", "engine", "engineId", opts.EngineID, "group", opts.Group),
		startedAt: time.Now().UTC(),
		cfgCache:  newConfigCache(),
		bundles:   map[string]*runningBundle{},
	}, nil
}

// Start loads initial config from NATS KV, starts watching config and bundle
// deployments for this engine's target group, subscribes to replay RPC subjects,
// and begins publishing heartbeats.
func (e *Engine) Start(ctx context.Context) error {
	if err := os.MkdirAll(e.opts.WorkBaseDir, 0o750); err != nil {
		return fmt.Errorf("creating engine work dir %s: %w", e.opts.WorkBaseDir, err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	e.cancel = cancel

	e.replayMu.Lock()
	e.replayClosed = false
	e.replayMu.Unlock()

	e.auditPub = audit.NewPublisher(e.opts.Broker, e.opts.AuditMode, e.logger)

	var (
		cfgWatcher    jetstream.KeyWatcher
		bundleWatcher jetstream.KeyWatcher
	)
	cleanupOnFail := func() {
		if e.groupReplaySub != nil {
			_ = e.groupReplaySub.Unsubscribe()
			e.groupReplaySub = nil
		}
		if e.engineReplaySub != nil {
			_ = e.engineReplaySub.Unsubscribe()
			e.engineReplaySub = nil
		}
		e.replayMu.Lock()
		e.replayClosed = true
		e.replayMu.Unlock()

		if bundleWatcher != nil {
			_ = bundleWatcher.Stop()
		}
		if cfgWatcher != nil {
			_ = cfgWatcher.Stop()
		}
		cancel()
		e.wg.Wait()

		if e.auditPub != nil {
			drainCtx, drainCancel := context.WithTimeout(context.Background(), e.opts.GracefulTimeout)
			_ = e.auditPub.Close(drainCtx)
			drainCancel()
			e.auditPub = nil
		}
	}

	// 1. Hydrate config cache synchronously before loading any bundles.
	if err := e.loadInitialConfig(runCtx); err != nil {
		cleanupOnFail()
		return fmt.Errorf("loading initial config from KV: %w", err)
	}

	// 2. Start config KV watcher.
	var err error
	cfgWatcher, err = e.opts.Broker.ConfigKV().WatchAll(runCtx, jetstream.UpdatesOnly())
	if err != nil {
		cleanupOnFail()
		return fmt.Errorf("watching config KV: %w", err)
	}

	// 3. Start bundle KV watcher filtered to "<group>.*".
	bundlePattern := e.opts.Group + ".*"
	bundleWatcher, err = e.opts.Broker.BundlesKV().Watch(runCtx, bundlePattern)
	if err != nil {
		cleanupOnFail()
		return fmt.Errorf("watching bundles KV (%s): %w", bundlePattern, err)
	}

	// 4. Subscribe to NATS Core replay RPC subjects (group queue + engine-targeted).
	nc := e.opts.Broker.Conn()
	if nc == nil {
		cleanupOnFail()
		return errors.New("broker NATS connection is not initialized")
	}

	groupSubj := broker.GroupReplaySubject(e.opts.Group)
	queueName := "siroq-replay-" + e.opts.Group
	groupSub, err := nc.QueueSubscribe(groupSubj, queueName, func(msg *nats.Msg) {
		e.dispatchReplayMsg(runCtx, msg)
	})
	if err != nil {
		cleanupOnFail()
		return fmt.Errorf("subscribing to group replay %s: %w", groupSubj, err)
	}
	e.groupReplaySub = groupSub

	engineSubj := broker.EngineReplaySubject(e.opts.EngineID)
	engineSub, err := nc.Subscribe(engineSubj, func(msg *nats.Msg) {
		e.dispatchReplayMsg(runCtx, msg)
	})
	if err != nil {
		cleanupOnFail()
		return fmt.Errorf("subscribing to engine replay %s: %w", engineSubj, err)
	}
	e.engineReplaySub = engineSub

	e.wg.Add(3)
	go e.watchConfigLoop(runCtx, cfgWatcher)
	go e.watchBundlesLoop(runCtx, bundleWatcher)
	go e.heartbeatLoop(runCtx)

	e.publishHeartbeat(runCtx)
	e.logger.Info("siroq engine started", "bundlePattern", bundlePattern, "groupReplaySubject", groupSubj, "engineReplaySubject", engineSubj)
	return nil
}

// Stop gracefully stops replay RPC subscriptions, background watchers, running
// mediation contexts, and drains the audit publisher.
func (e *Engine) Stop() {
	// 1. Unsubscribe replay subscriptions first so no new RPCs arrive.
	if e.groupReplaySub != nil {
		_ = e.groupReplaySub.Unsubscribe()
		e.groupReplaySub = nil
	}
	if e.engineReplaySub != nil {
		_ = e.engineReplaySub.Unsubscribe()
		e.engineReplaySub = nil
	}
	e.replayMu.Lock()
	e.replayClosed = true
	e.replayMu.Unlock()

	// 2. Cancel watchers/heartbeat and wait for all watchers, heartbeat, and in-flight RPCs.
	if e.cancel != nil {
		e.cancel()
	}
	e.wg.Wait()

	// 3. Stop all running CamelContexts and clean up work directories.
	e.mu.Lock()
	toStop := make([]*runningBundle, 0, len(e.bundles))
	for _, rb := range e.bundles {
		toStop = append(toStop, rb)
	}
	e.bundles = map[string]*runningBundle{}
	e.mu.Unlock()

	for _, rb := range toStop {
		if rb.elector != nil {
			rb.elector.Stop()
		}
		if rb.camelCtx != nil {
			if err := rb.camelCtx.GracefulStop(e.opts.GracefulTimeout); err != nil {
				e.logger.Warn("graceful stop error", "mediation", rb.deployment.MediationName, "error", err)
			}
		}
		if rb.singleton {
			e.opts.Metrics.SetSingletonLeader(e.opts.EngineID, e.opts.Group, rb.deployment.MediationName, false)
		}
		if rb.workDir != "" {
			_ = os.RemoveAll(rb.workDir)
		}
	}
	_ = os.RemoveAll(e.opts.WorkBaseDir)

	// 4. Drain and close audit publisher last so in-flight routes/replays never hit closed channel.
	if e.auditPub != nil {
		drainCtx, drainCancel := context.WithTimeout(context.Background(), e.opts.GracefulTimeout)
		if err := e.auditPub.Close(drainCtx); err != nil {
			e.logger.Warn("audit publisher close error", "error", err)
		}
		drainCancel()
		e.auditPub = nil
	}

	e.logger.Info("siroq engine stopped")
}

// Status returns a snapshot of the engine's live status and running mediations.
func (e *Engine) Status() broker.EngineStatus {
	e.mu.RLock()
	defer e.mu.RUnlock()

	meds := make([]broker.MediationState, 0, len(e.bundles))
	for _, rb := range e.bundles {
		routesCopy := append([]string{}, rb.routes...)
		meds = append(meds, broker.MediationState{
			Name:      rb.deployment.MediationName,
			Version:   rb.deployment.Version,
			Checksum:  rb.deployment.Checksum,
			State:     rb.state,
			Role:      rb.role,
			Routes:    routesCopy,
			LastError: rb.lastError,
			UpdatedAt: rb.updatedAt,
		})
	}
	sort.Slice(meds, func(i, j int) bool { return meds[i].Name < meds[j].Name })

	return broker.EngineStatus{
		EngineID:   e.opts.EngineID,
		Group:      e.opts.Group,
		Version:    e.opts.Version,
		StartedAt:  e.startedAt,
		LastSeen:   time.Now().UTC(),
		Mediations: meds,
	}
}

// ValidateBundle performs a dry-run validation of a parsed bundle (manifest,
// required properties/secrets, YAML route compilation, and route.Validate) without
// starting any route consumers.
func ValidateBundle(
	b *bundle.Bundle,
	lookup ConfigLookup,
	seal *crypto.Seal,
	policy ComponentPolicy,
) ([]string, error) {
	if b == nil {
		return nil, errors.New("bundle must not be nil")
	}

	tmpDir, err := os.MkdirTemp("", "siroq-validate-*")
	if err != nil {
		return nil, fmt.Errorf("creating temp validation dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	camelCtx, routeIDs, _, _, err := buildBundleContext(b, tmpDir, lookup, seal, policy, "", nil, nil, nil, nil)
	if err != nil {
		return nil, err
	}
	for _, r := range camelCtx.GetRoutes() {
		if err := r.Validate(); err != nil {
			return nil, fmt.Errorf("route %s validation failed: %w", r.ID, err)
		}
	}
	return routeIDs, nil
}

func (e *Engine) loadInitialConfig(ctx context.Context) error {
	keys, err := e.opts.Broker.ConfigKV().Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil
		}
		return err
	}
	for _, k := range keys {
		if strings.HasPrefix(k, "sdkkey.") {
			continue
		}
		entry, err := e.opts.Broker.ConfigKV().Get(ctx, k)
		if err != nil {
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				continue
			}
			return err
		}
		var rec broker.ConfigRecord
		if err := json.Unmarshal(entry.Value(), &rec); err != nil {
			e.logger.Warn("ignoring invalid config record in KV", "key", k, "error", err)
			continue
		}
		e.cfgCache.Set(rec)
	}
	return nil
}

func (e *Engine) watchConfigLoop(ctx context.Context, watcher jetstream.KeyWatcher) {
	defer e.wg.Done()
	defer func() { _ = watcher.Stop() }()

	for {
		select {
		case <-ctx.Done():
			return
		case entry, ok := <-watcher.Updates():
			if !ok {
				return
			}
			if entry == nil || strings.HasPrefix(entry.Key(), "sdkkey.") {
				continue
			}
			if entry.Operation() == jetstream.KeyValueDelete || entry.Operation() == jetstream.KeyValuePurge {
				e.cfgCache.DeleteByKVKey(entry.Key())
				continue
			}
			var rec broker.ConfigRecord
			if err := json.Unmarshal(entry.Value(), &rec); err != nil {
				e.logger.Warn("ignoring malformed config update", "key", entry.Key(), "error", err)
				continue
			}
			e.cfgCache.Set(rec)
			e.logger.Info("config updated in engine cache", "scope", rec.Scope, "key", rec.Key, "isSecret", rec.IsSecret)
		}
	}
}

func (e *Engine) watchBundlesLoop(ctx context.Context, watcher jetstream.KeyWatcher) {
	defer e.wg.Done()
	defer func() { _ = watcher.Stop() }()

	for {
		select {
		case <-ctx.Done():
			return
		case entry, ok := <-watcher.Updates():
			if !ok {
				return
			}
			if entry == nil {
				// End of initial KV snapshot replay.
				e.publishHeartbeat(ctx)
				continue
			}

			medName := strings.TrimPrefix(entry.Key(), e.opts.Group+".")
			if entry.Operation() == jetstream.KeyValueDelete || entry.Operation() == jetstream.KeyValuePurge {
				e.unloadBundle(ctx, medName)
				continue
			}

			var dep broker.BundleDeployment
			if err := json.Unmarshal(entry.Value(), &dep); err != nil {
				e.logger.Error("failed to unmarshal bundle deployment", "key", entry.Key(), "error", err)
				continue
			}
			e.reconcileBundle(ctx, dep)
		}
	}
}

func (e *Engine) heartbeatLoop(ctx context.Context) {
	defer e.wg.Done()

	ticker := time.NewTicker(e.opts.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.publishHeartbeat(ctx)
		}
	}
}

func (e *Engine) publishHeartbeat(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	st := e.Status()
	if err := e.opts.Broker.PutEngineStatus(ctx, st); err != nil {
		e.logger.Warn("failed to publish engine heartbeat", "error", err)
	}
}

func (e *Engine) unloadBundle(ctx context.Context, mediationName string) {
	e.mu.Lock()
	existing, ok := e.bundles[mediationName]
	if ok {
		delete(e.bundles, mediationName)
	}
	e.mu.Unlock()

	if !ok {
		return
	}
	if existing.elector != nil {
		existing.elector.Stop()
	}
	if existing.camelCtx != nil {
		if err := existing.camelCtx.GracefulStop(e.opts.GracefulTimeout); err != nil {
			e.logger.Warn("error stopping unloaded bundle", "mediation", mediationName, "error", err)
		}
	}
	if existing.singleton {
		e.opts.Metrics.SetSingletonLeader(e.opts.EngineID, e.opts.Group, mediationName, false)
	}
	if existing.workDir != "" {
		_ = os.RemoveAll(existing.workDir)
	}
	e.logger.Info("mediation unloaded", "mediation", mediationName)
	e.publishHeartbeat(ctx)
}

// reconcileBundle applies a desired BundleDeployment with atomic build/validation
// and automatic rollback to the previous running version if startup fails.
func (e *Engine) reconcileBundle(ctx context.Context, dep broker.BundleDeployment) {
	name := dep.MediationName

	if dep.DesiredState == "STOPPED" {
		e.stopBundle(ctx, dep)
		return
	}

	e.mu.RLock()
	existing := e.bundles[name]
	if existing != nil && (existing.state == "RUNNING" || existing.state == "STANDBY") &&
		existing.deployment.Version == dep.Version &&
		existing.deployment.Checksum == dep.Checksum {
		e.mu.RUnlock()
		return
	}
	e.mu.RUnlock()

	// Step 1: Parse and build candidate CamelContext WITHOUT interrupting any running version.
	candidate, err := e.prepareCandidate(dep)
	if err != nil {
		e.logger.Error("hot-reload rejected; keeping previous version",
			"mediation", name, "version", dep.Version, "error", err)
		e.recordFailure(ctx, dep, existing, err)
		return
	}

	// Step 2: Gracefully stop existing CamelContext & release any singleton lease.
	var prevDep *broker.BundleDeployment
	if existing != nil {
		if existing.elector != nil {
			existing.elector.Stop()
		}
		if existing.camelCtx != nil {
			depCopy := existing.deployment
			prevDep = &depCopy
			if err := existing.camelCtx.GracefulStop(e.opts.GracefulTimeout); err != nil {
				e.logger.Warn("previous bundle graceful stop returned error",
					"mediation", name, "prevVersion", existing.deployment.Version, "error", err)
			}
		}
	}

	// Step 3: Singleton bundles coordinate active leadership via NATS KV siroq_locks.
	if candidate.singleton && e.opts.Broker.LocksKV() != nil {
		candidate.state = "STANDBY"
		candidate.role = "STANDBY"
		candidate.updatedAt = time.Now().UTC()

		oldDir := ""
		e.mu.Lock()
		if cur := e.bundles[name]; cur != nil {
			oldDir = cur.workDir
		}
		e.bundles[name] = candidate
		e.mu.Unlock()
		if oldDir != "" && oldDir != candidate.workDir {
			_ = os.RemoveAll(oldDir)
		}

		e.opts.Metrics.SetSingletonLeader(e.opts.EngineID, e.opts.Group, name, false)
		elector := newLeaderElector(
			e.opts.Broker.LocksKV(),
			e.opts.Group,
			name,
			e.opts.EngineID,
			e.opts.LeaseRenewInterval,
			func() error {
				if err := candidate.camelCtx.Start(); err != nil {
					e.mu.Lock()
					candidate.state = "FAILED"
					candidate.role = "STANDBY"
					candidate.lastError = err.Error()
					candidate.updatedAt = time.Now().UTC()
					e.mu.Unlock()
					e.opts.Metrics.SetSingletonLeader(e.opts.EngineID, e.opts.Group, name, false)
					e.publishHeartbeat(ctx)
					return err
				}
				e.mu.Lock()
				candidate.state = "RUNNING"
				candidate.role = "LEADER"
				candidate.lastError = ""
				candidate.updatedAt = time.Now().UTC()
				e.mu.Unlock()
				e.opts.Metrics.SetSingletonLeader(e.opts.EngineID, e.opts.Group, name, true)
				e.publishHeartbeat(ctx)
				return nil
			},
			func() {
				if err := candidate.camelCtx.GracefulStop(e.opts.GracefulTimeout); err != nil {
					e.logger.Warn("error stopping demoted singleton bundle", "mediation", name, "error", err)
				}
				e.mu.Lock()
				candidate.state = "STANDBY"
				candidate.role = "STANDBY"
				candidate.updatedAt = time.Now().UTC()
				e.mu.Unlock()
				e.opts.Metrics.SetSingletonLeader(e.opts.EngineID, e.opts.Group, name, false)
				e.publishHeartbeat(ctx)
			},
			e.logger,
		)
		e.mu.Lock()
		candidate.elector = elector
		e.mu.Unlock()

		acquired := elector.Start(ctx)
		e.logger.Info("singleton mediation reconciled",
			"mediation", name, "version", dep.Version, "leader", acquired, "routes", candidate.routes)
		e.publishHeartbeat(ctx)
		return
	}

	// Non-singleton bundle: start immediately on every engine in the group.
	if err := candidate.camelCtx.Start(); err != nil {
		e.logger.Error("new mediation failed to start; attempting automatic rollback",
			"mediation", name, "version", dep.Version, "error", err)
		_ = os.RemoveAll(candidate.workDir)

		if prevDep != nil {
			if rolledBack, rbErr := e.prepareAndStart(*prevDep); rbErr == nil {
				rolledBack.lastError = fmt.Sprintf("rolled back from %s: %v", dep.Version, err)
				e.mu.Lock()
				oldDir := ""
				if cur := e.bundles[name]; cur != nil {
					oldDir = cur.workDir
				}
				e.bundles[name] = rolledBack
				e.mu.Unlock()
				if oldDir != "" && oldDir != rolledBack.workDir {
					_ = os.RemoveAll(oldDir)
				}
				e.logger.Warn("automatic rollback succeeded", "mediation", name, "restoredVersion", prevDep.Version)
				e.publishHeartbeat(ctx)
				return
			}
		}

		e.recordFailure(ctx, dep, nil, err)
		return
	}

	candidate.state = "RUNNING"
	candidate.role = "ACTIVE"
	candidate.updatedAt = time.Now().UTC()

	oldDir := ""
	e.mu.Lock()
	if cur := e.bundles[name]; cur != nil {
		oldDir = cur.workDir
	}
	e.bundles[name] = candidate
	e.mu.Unlock()

	if oldDir != "" && oldDir != candidate.workDir {
		_ = os.RemoveAll(oldDir)
	}

	e.logger.Info("mediation hot-reloaded",
		"mediation", name, "version", dep.Version, "routes", candidate.routes)
	e.publishHeartbeat(ctx)
}

func (e *Engine) stopBundle(ctx context.Context, dep broker.BundleDeployment) {
	name := dep.MediationName

	e.mu.Lock()
	existing := e.bundles[name]
	e.bundles[name] = &runningBundle{
		deployment: dep,
		state:      "STOPPED",
		routes:     []string{},
		updatedAt:  time.Now().UTC(),
	}
	e.mu.Unlock()

	if existing != nil {
		if existing.elector != nil {
			existing.elector.Stop()
		}
		if existing.camelCtx != nil {
			if err := existing.camelCtx.GracefulStop(e.opts.GracefulTimeout); err != nil {
				e.logger.Warn("error stopping mediation", "mediation", name, "error", err)
			}
		}
		if existing.singleton {
			e.opts.Metrics.SetSingletonLeader(e.opts.EngineID, e.opts.Group, name, false)
		}
		if existing.workDir != "" {
			_ = os.RemoveAll(existing.workDir)
		}
	}

	e.logger.Info("mediation stopped", "mediation", name, "version", dep.Version)
	e.publishHeartbeat(ctx)
}

func (e *Engine) recordFailure(ctx context.Context, dep broker.BundleDeployment, keep *runningBundle, cause error) {
	e.mu.Lock()
	if keep != nil && keep.state == "RUNNING" {
		keep.lastError = fmt.Sprintf("rejected %s: %v", dep.Version, cause)
		keep.updatedAt = time.Now().UTC()
	} else {
		e.bundles[dep.MediationName] = &runningBundle{
			deployment: dep,
			state:      "FAILED",
			routes:     []string{},
			lastError:  cause.Error(),
			updatedAt:  time.Now().UTC(),
		}
	}
	e.mu.Unlock()
	e.publishHeartbeat(ctx)
}

func (e *Engine) prepareAndStart(dep broker.BundleDeployment) (*runningBundle, error) {
	rb, err := e.prepareCandidate(dep)
	if err != nil {
		return nil, err
	}
	if err := rb.camelCtx.Start(); err != nil {
		_ = os.RemoveAll(rb.workDir)
		return nil, err
	}
	rb.state = "RUNNING"
	rb.updatedAt = time.Now().UTC()
	return rb, nil
}

func (e *Engine) prepareCandidate(dep broker.BundleDeployment) (*runningBundle, error) {
	parsed, err := bundle.ParseArchive(dep.Archive)
	if err != nil {
		return nil, fmt.Errorf("parsing bundle archive: %w", err)
	}

	workDir, err := os.MkdirTemp(e.opts.WorkBaseDir, fmt.Sprintf("%s-%s-*", dep.MediationName, dep.Version))
	if err != nil {
		return nil, fmt.Errorf("creating bundle work dir: %w", err)
	}

	camelCtx, routeIDs, masker, singleton, err := buildBundleContext(
		parsed,
		workDir,
		e.cfgCache,
		e.opts.Seal,
		e.opts.Policy,
		e.opts.EngineID,
		e.opts.Broker,
		e.auditPub,
		e.opts.Metrics,
		e.logger,
	)
	if err != nil {
		_ = os.RemoveAll(workDir)
		return nil, err
	}

	return &runningBundle{
		deployment: dep,
		camelCtx:   camelCtx,
		masker:     masker,
		workDir:    workDir,
		routes:     routeIDs,
		singleton:  singleton,
		updatedAt:  time.Now().UTC(),
	}, nil
}

func buildBundleContext(
	b *bundle.Bundle,
	workDir string,
	lookup ConfigLookup,
	seal *crypto.Seal,
	policy ComponentPolicy,
	engineID string,
	brk *broker.Broker,
	auditPub *audit.Publisher,
	metrics *observability.Metrics,
	logger *slog.Logger,
) (*gocamel.CamelContext, []string, *audit.Masker, bool, error) {
	medName := b.Manifest.Metadata.Name

	var (
		resolvedSecrets []string
		seenSecret      = map[string]struct{}{}
	)
	addSecret := func(s string) {
		if s == "" {
			return
		}
		if _, exists := seenSecret[s]; !exists {
			seenSecret[s] = struct{}{}
			resolvedSecrets = append(resolvedSecrets, s)
		}
	}

	// Validate required properties & secrets declared in mediation.yaml up front.
	for _, prop := range b.Manifest.Spec.RequiredProperties {
		if _, err := resolveValue(medName, "prop", prop, lookup, seal); err != nil {
			return nil, nil, nil, false, err
		}
	}
	for _, sec := range b.Manifest.Spec.RequiredSecrets {
		val, err := resolveValue(medName, "secret", sec, lookup, seal)
		if err != nil {
			return nil, nil, nil, false, err
		}
		addSecret(val)
	}

	// Materialize non-route resources (schemas/, templates/) into the isolated workDir.
	for relPath, content := range b.Resources {
		dst := filepath.Join(workDir, filepath.FromSlash(relPath))
		if err := os.MkdirAll(filepath.Dir(dst), 0o750); err != nil {
			return nil, nil, nil, false, fmt.Errorf("creating resource dir for %s: %w", relPath, err)
		}
		if err := os.WriteFile(dst, content, 0o600); err != nil {
			return nil, nil, nil, false, fmt.Errorf("writing resource %s: %w", relPath, err)
		}
	}

	type preparedRouteFile struct {
		name         string
		rawYAML      []byte
		resolvedYAML []byte
	}

	routeFiles := b.SortedRouteNames()
	prepared := make([]preparedRouteFile, 0, len(routeFiles))
	for _, routeFile := range routeFiles {
		rawYAML := b.Routes[routeFile]
		resolvedYAML, fileSecrets, err := resolvePlaceholders(medName, workDir, rawYAML, lookup, seal)
		if err != nil {
			return nil, nil, nil, false, fmt.Errorf("%s: %w", routeFile, err)
		}
		for _, s := range fileSecrets {
			addSecret(s)
		}
		if err := validateYAMLComponentPolicy(resolvedYAML, policy); err != nil {
			return nil, nil, nil, false, fmt.Errorf("%s: %w", routeFile, err)
		}
		prepared = append(prepared, preparedRouteFile{
			name:         routeFile,
			rawYAML:      rawYAML,
			resolvedYAML: resolvedYAML,
		})
	}

	masker, err := audit.NewMasker(b.Manifest.Spec.Audit, resolvedSecrets)
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("invalid audit masking config: %w", err)
	}

	camelCtx := gocamel.NewCamelContext()
	RegisterComponents(camelCtx, policy)
	if err := RegisterDefaultRepositories(camelCtx, medName, brk); err != nil {
		return nil, nil, nil, false, err
	}
	if err := RegisterBundleScripts(camelCtx, b, lookup, seal, logger); err != nil {
		return nil, nil, nil, false, err
	}
	if brk != nil && brk.Conn() != nil {
		for _, scheme := range []string{"nats", "nats-js"} {
			if comp, err := camelCtx.GetComponent(scheme); err == nil {
				if nc, ok := comp.(*camelNATS.NATSComponent); ok {
					nc.SetDefaultConn(brk.Conn())
					break
				}
			}
		}
	}

	var (
		routeIDs []string
		graphs   []*yamldsl.Graph
	)
	for _, rf := range prepared {
		var (
			graph    *yamldsl.Graph
			fromByID map[string]string
		)
		if g, gErr := yamldsl.ParseAndValidate(rf.rawYAML); gErr == nil && g != nil {
			graph = g
			graphs = append(graphs, g)
			fromByID = make(map[string]string, len(g.Routes))
			for _, spec := range g.Routes {
				if spec != nil && spec.ID != "" {
					fromByID[spec.ID] = spec.From.URI
				}
			}
			for _, bean := range g.ReferencedBeans {
				if bean.Kind == "process" {
					if _, exists := camelCtx.GetComponentRegistry().Lookup(bean.Name); !exists {
						return nil, nil, nil, false, fmt.Errorf("%s: referenced processor %q not found in bundle scripts or registry", rf.name, bean.Name)
					}
				}
			}
		}

		routes, err := yamldsl.LoadRoutesFromBytes(camelCtx, rf.resolvedYAML)
		if err != nil {
			return nil, nil, nil, false, fmt.Errorf("%s: %w", rf.name, err)
		}
		for i, r := range routes {
			if err := r.Validate(); err != nil {
				return nil, nil, nil, false, fmt.Errorf("%s: route %s invalid: %w", rf.name, r.ID, err)
			}

			fromURI := fromByID[r.ID]
			if fromURI == "" && graph != nil && len(graph.Routes) == len(routes) && i < len(graph.Routes) && graph.Routes[i] != nil && graph.Routes[i].ID == "" {
				fromURI = graph.Routes[i].From.URI
			}

			r.EnableMessageHistory()
			r.Intercept(correlationInterceptor(medName))
			r.Intercept(observability.TracingInterceptor())
			if metrics != nil {
				r.Intercept(metrics.RouteInterceptor(medName))
			}
			if auditPub != nil {
				r.Intercept(audit.NewInterceptor(audit.InterceptorConfig{
					MediationName:    medName,
					MediationVersion: b.Manifest.Metadata.Version,
					EngineID:         engineID,
					FromURI:          fromURI,
					Policy:           b.Manifest.Spec.Audit,
					Masker:           masker,
					Broker:           brk,
					Publisher:        auditPub,
					Logger:           logger,
				}))
			}
			routeIDs = append(routeIDs, r.ID)
		}
	}

	return camelCtx, routeIDs, masker, isSingletonBundle(b, graphs), nil
}

// RegisterDefaultRepositories binds Siroq's built-in stateful repositories into
// camelCtx's component registry so YAML routes can reference them directly
// (e.g. `aggregationRepository: nats-kv` or `aggregationRepository: memory`).
// When brk is nil (offline validation or `siroq test`), "nats-kv" falls back to
// an isolated in-memory repository so routes validate and test without NATS.
func RegisterDefaultRepositories(camelCtx *gocamel.CamelContext, mediationName string, brk *broker.Broker) error {
	if camelCtx == nil {
		return nil
	}
	reg := camelCtx.GetComponentRegistry()
	reg.Bind("memory", gocamel.NewMemoryAggregationRepository())

	if brk != nil && brk.AggregationsKV() != nil {
		kvRepo, err := camelNATS.NewNATSKVAggregationRepository(brk.AggregationsKV(), camelNATS.NATSKVAggregationOptions{
			Prefix: mediationName,
		})
		if err != nil {
			return fmt.Errorf("initializing nats-kv aggregation repository for %s: %w", mediationName, err)
		}
		reg.Bind("nats-kv", kvRepo)
	} else {
		reg.Bind("nats-kv", gocamel.NewMemoryAggregationRepository())
	}
	return nil
}

// RegisterBundleScripts compiles all JavaScript processor files under scripts/
// in b and binds them into camelCtx's registry as "script:<relPath>",
// "script:<name>.js", and (when unambiguous) "script:<name>".
func RegisterBundleScripts(
	camelCtx *gocamel.CamelContext,
	b *bundle.Bundle,
	lookup ConfigLookup,
	seal *crypto.Seal,
	logger *slog.Logger,
) error {
	scriptNames := b.SortedScriptNames()
	if len(scriptNames) == 0 {
		return nil
	}

	medName := b.Manifest.Metadata.Name
	allowedSecrets := make(map[string]struct{}, len(b.Manifest.Spec.RequiredSecrets))
	for _, sec := range b.Manifest.Spec.RequiredSecrets {
		allowedSecrets[sec] = struct{}{}
	}

	propResolver := func(key string) (string, bool) {
		val, err := resolveValue(medName, "prop", key, lookup, seal)
		if err != nil {
			return "", false
		}
		return val, true
	}
	secretResolver := func(key string) (string, bool) {
		if _, ok := allowedSecrets[key]; !ok {
			return "", false
		}
		val, err := resolveValue(medName, "secret", key, lookup, seal)
		if err != nil {
			return "", false
		}
		return val, true
	}

	// Count short basenames so we only bind unambiguous "script:<stem>" aliases.
	stemCounts := make(map[string]int, len(scriptNames))
	for _, rel := range scriptNames {
		base := path.Base(rel)
		stem := strings.TrimSuffix(base, path.Ext(base))
		stemCounts[stem]++
	}

	scripts := b.ScriptFiles()
	reg := camelCtx.GetComponentRegistry()
	for _, rel := range scriptNames {
		proc, err := scripting.CompileJS(rel, string(scripts[rel]), scripting.Options{
			Mediation:      medName,
			PropResolver:   propResolver,
			SecretResolver: secretResolver,
			Logger:         logger,
		})
		if err != nil {
			return err
		}

		reg.Bind("script:"+rel, proc)
		trimmed := strings.TrimPrefix(rel, "scripts/")
		reg.Bind("script:"+trimmed, proc)
		trimmedNoExt := strings.TrimSuffix(trimmed, path.Ext(trimmed))
		reg.Bind("script:"+trimmedNoExt, proc)

		base := path.Base(rel)
		stem := strings.TrimSuffix(base, path.Ext(base))
		if stemCounts[stem] == 1 {
			reg.Bind("script:"+stem, proc)
		}
	}
	return nil
}

// ResolveBundlePlaceholders expands {{prop:...}}, {{secret:...}}, and {{bundle.dir}}
// in rawYAML using lookup and seal (used by the offline mediation test runner).
func ResolveBundlePlaceholders(
	medName, workDir string,
	rawYAML []byte,
	lookup ConfigLookup,
	seal *crypto.Seal,
) ([]byte, error) {
	out, _, err := resolvePlaceholders(medName, workDir, rawYAML, lookup, seal)
	return out, err
}

// validateYAMLComponentPolicy inspects all endpoint URIs declared in a YAML
// route document and rejects any scheme forbidden by policy before startup.
func validateYAMLComponentPolicy(data []byte, policy ComponentPolicy) error {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil // let yamldsl report detailed syntax errors
	}
	return walkYAMLURIs(&doc, policy)
}

func walkYAMLURIs(node *yaml.Node, policy ComponentPolicy) error {
	if node == nil {
		return nil
	}
	if node.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(node.Content); i += 2 {
			k := node.Content[i].Value
			v := node.Content[i+1]
			switch k {
			case "uri", "to", "toD", "wireTap", "deadLetterUri":
				if v.Kind == yaml.ScalarNode {
					if scheme, _, found := strings.Cut(strings.TrimSpace(v.Value), ":"); found {
						scheme = strings.ToLower(strings.TrimSpace(scheme))
						if scheme != "" && policy.isDisabled(scheme) {
							return fmt.Errorf("component %q is disabled by engine policy (uri %q)", scheme, v.Value)
						}
					}
				}
			}
			if err := walkYAMLURIs(v, policy); err != nil {
				return err
			}
		}
		return nil
	}
	for _, child := range node.Content {
		if err := walkYAMLURIs(child, policy); err != nil {
			return err
		}
	}
	return nil
}

func correlationInterceptor(mediationName string) gocamel.RouteInterceptor {
	return func(route *gocamel.Route, next func(*gocamel.Exchange) error) func(*gocamel.Exchange) error {
		return func(exchange *gocamel.Exchange) error {
			msg := exchange.GetIn()
			if msg != nil {
				if corrID, ok := msg.GetHeaderAsString(HeaderCorrelationID); !ok || corrID == "" {
					msg.SetHeader(HeaderCorrelationID, uuid.NewString())
				}
				msg.SetHeader(HeaderMediation, mediationName)
			}
			return next(exchange)
		}
	}
}

func (e *Engine) dispatchReplayMsg(ctx context.Context, msg *nats.Msg) {
	e.replayMu.RLock()
	if e.replayClosed || ctx.Err() != nil {
		e.replayMu.RUnlock()
		e.respondReplayResult(msg, broker.ReplayResult{
			EngineID: e.opts.EngineID,
			Status:   "ERROR",
			Error:    "engine is shutting down",
		})
		return
	}
	e.wg.Add(1)
	e.replayMu.RUnlock()

	go func() {
		defer e.wg.Done()
		var cmd broker.ReplayCommand
		if err := json.Unmarshal(msg.Data, &cmd); err != nil {
			e.respondReplayResult(msg, broker.ReplayResult{
				EngineID: e.opts.EngineID,
				Status:   "ERROR",
				Error:    fmt.Sprintf("invalid replay command: %v", err),
			})
			return
		}
		res := e.handleReplayRPC(ctx, cmd)
		e.respondReplayResult(msg, res)
	}()
}

func (e *Engine) respondReplayResult(msg *nats.Msg, res broker.ReplayResult) {
	if msg == nil || msg.Reply == "" {
		return
	}
	raw, err := json.Marshal(res)
	if err != nil {
		e.logger.Warn("failed to marshal replay result", "error", err)
		return
	}
	if err := msg.Respond(raw); err != nil {
		e.logger.Warn("failed to send replay RPC response", "error", err)
	}
}

func (e *Engine) handleReplayRPC(ctx context.Context, cmd broker.ReplayCommand) broker.ReplayResult {
	e.mu.RLock()
	rb := e.bundles[cmd.MediationName]
	var (
		camelCtx *gocamel.CamelContext
		state    string
		masker   *audit.Masker
	)
	if rb != nil {
		camelCtx = rb.camelCtx
		state = rb.state
		masker = rb.masker
	}
	e.mu.RUnlock()

	if rb == nil || state != "RUNNING" || camelCtx == nil {
		return broker.ReplayResult{
			CorrelationID: cmd.CorrelationID,
			EngineID:      e.opts.EngineID,
			MediationName: cmd.MediationName,
			RouteID:       cmd.RouteID,
			Status:        "ERROR",
			Error:         fmt.Sprintf("mediation %q is not running on engine %s", cmd.MediationName, e.opts.EngineID),
		}
	}

	r := camelCtx.GetRoute(cmd.RouteID)
	if r == nil {
		return broker.ReplayResult{
			CorrelationID: cmd.CorrelationID,
			EngineID:      e.opts.EngineID,
			MediationName: cmd.MediationName,
			RouteID:       cmd.RouteID,
			Status:        "ERROR",
			Error:         fmt.Sprintf("route %q not found in mediation %q", cmd.RouteID, cmd.MediationName),
		}
	}

	body := cmd.Body
	if len(body) == 0 && cmd.BodyRef != "" {
		if e.opts.Broker == nil {
			return broker.ReplayResult{
				CorrelationID: cmd.CorrelationID,
				EngineID:      e.opts.EngineID,
				MediationName: cmd.MediationName,
				RouteID:       cmd.RouteID,
				Status:        "ERROR",
				Error:         "broker not configured to load payload reference",
			}
		}
		loaded, err := e.opts.Broker.GetPayload(ctx, cmd.BodyRef)
		if err != nil {
			errMsg := fmt.Sprintf("loading payload %s: %v", cmd.BodyRef, err)
			if masker != nil {
				errMsg = masker.ScrubString(errMsg)
			}
			return broker.ReplayResult{
				CorrelationID: cmd.CorrelationID,
				EngineID:      e.opts.EngineID,
				MediationName: cmd.MediationName,
				RouteID:       cmd.RouteID,
				Status:        "ERROR",
				Error:         errMsg,
			}
		}
		body = loaded
	}

	exID := newExchangeID()
	corrID := cmd.CorrelationID
	if corrID == "" {
		corrID = uuid.NewString()
	}

	ex := gocamel.NewExchange(ctx)
	ex.In.SetBody(body)
	for k, v := range cmd.Headers {
		if isManagedReplayHeader(k) {
			continue
		}
		ex.In.SetHeader(k, v)
	}
	ex.In.SetHeader(audit.HeaderExchangeID, exID)
	ex.In.SetHeader(audit.HeaderReplay, "true")
	if cmd.ParentExchangeID != "" {
		ex.In.SetHeader(audit.HeaderParentExchangeID, cmd.ParentExchangeID)
	}
	if cmd.ReplayedBy != "" {
		ex.In.SetHeader(audit.HeaderReplayedBy, cmd.ReplayedBy)
	}
	ex.In.SetHeader(audit.HeaderCorrelationID, corrID)
	ex.In.SetHeader(audit.HeaderMediation, cmd.MediationName)
	ex.In.SetHeader(audit.HeaderRouteID, cmd.RouteID)

	started := time.Now()
	err := gocamel.CompleteExchange(ex, gocamel.ProcessSafely(r, ex))
	durationMs := time.Since(started).Milliseconds()

	status := "OK"
	var errMsg string
	if err != nil {
		status = "ERROR"
		errMsg = err.Error()
	} else if gocamel.IsDeadLettered(ex) {
		status = "ERROR"
		if val, ok := ex.GetProperty(gocamel.CamelExceptionCaught); ok && val != nil {
			errMsg = fmt.Sprint(val)
		} else {
			errMsg = "exchange was dead-lettered during replay"
		}
	}
	if errMsg != "" && masker != nil {
		errMsg = masker.ScrubString(errMsg)
	}

	return broker.ReplayResult{
		ExchangeID:    exID,
		CorrelationID: corrID,
		EngineID:      e.opts.EngineID,
		MediationName: cmd.MediationName,
		RouteID:       cmd.RouteID,
		Status:        status,
		Error:         errMsg,
		DurationMs:    durationMs,
	}
}

func isManagedReplayHeader(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case strings.ToLower(audit.HeaderExchangeID),
		strings.ToLower(audit.HeaderReplay),
		strings.ToLower(audit.HeaderParentExchangeID),
		strings.ToLower(audit.HeaderReplayedBy),
		strings.ToLower(audit.HeaderCorrelationID),
		strings.ToLower(audit.HeaderMediation),
		strings.ToLower(audit.HeaderRouteID):
		return true
	default:
		return false
	}
}

func newExchangeID() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}
