package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	yamldsl "github.com/tranchida/gocamel/dsl/yaml"
	"github.com/tranchida/siroq/internal/bundle"
)

var singletonFromSchemes = map[string]bool{
	"timer": true,
	"cron":  true,
	"file":  true,
	"ftp":   true,
	"ftps":  true,
	"sftp":  true,
	"smb":   true,
	"mail":  true,
	"imap":  true,
	"imaps": true,
	"pop3":  true,
	"pop3s": true,
	"sql":   true,
}

// isSingletonBundle reports whether a bundle requires single-leader execution
// across engines in the same targetGroup (manifest.spec.singleton or polling from: scheme).
func isSingletonBundle(b *bundle.Bundle, graphs []*yamldsl.Graph) bool {
	if b != nil && b.Manifest.Spec.Singleton {
		return true
	}
	for _, g := range graphs {
		if g == nil {
			continue
		}
		for _, r := range g.Routes {
			if r == nil {
				continue
			}
			scheme := strings.ToLower(strings.TrimSpace(r.From.Scheme))
			if scheme == "" {
				scheme, _, _ = strings.Cut(strings.TrimSpace(r.From.URI), ":")
				scheme = strings.ToLower(scheme)
			}
			if singletonFromSchemes[scheme] {
				return true
			}
		}
	}
	return false
}

type leaseRecord struct {
	EngineID  string    `json:"engineId"`
	Group     string    `json:"group"`
	Mediation string    `json:"mediation"`
	UpdatedAt time.Time `json:"updatedAt"`
}

const (
	defaultAcquireBackoffInitial = 1 * time.Second
	defaultAcquireBackoffMax     = 30 * time.Second
)

// leaderElector manages a distributed NATS KV lease for a singleton mediation bundle.
// When this engine wins the lease, onAcquire() starts the bundle; when leadership is lost
// or released, onRelease() stops it cleanly.
type leaderElector struct {
	kv            jetstream.KeyValue
	lockKey       string
	engineID      string
	group         string
	mediation     string
	renewInterval time.Duration
	retryInitial  time.Duration
	retryMax      time.Duration
	onAcquire     func() error
	onRelease     func()
	logger        *slog.Logger

	mu          sync.Mutex
	isLeader    bool
	rev         uint64
	retryDelay  time.Duration
	nextRetryAt time.Time
	cancel      context.CancelFunc
	done        chan struct{}
}

func newLeaderElector(
	kv jetstream.KeyValue,
	group, mediation, engineID string,
	renewInterval time.Duration,
	onAcquire func() error,
	onRelease func(),
	logger *slog.Logger,
) *leaderElector {
	if renewInterval <= 0 {
		renewInterval = 3 * time.Second
	}
	return &leaderElector{
		kv:            kv,
		lockKey:       fmt.Sprintf("lock.%s.%s", group, mediation),
		engineID:      engineID,
		group:         group,
		mediation:     mediation,
		renewInterval: renewInterval,
		retryInitial:  defaultAcquireBackoffInitial,
		retryMax:      defaultAcquireBackoffMax,
		onAcquire:     onAcquire,
		onRelease:     onRelease,
		logger:        logger.With("lockKey", fmt.Sprintf("lock.%s.%s", group, mediation)),
	}
}

// Start attempts immediate lease acquisition and starts the background renew/watch loop.
// Returns true if leadership was acquired immediately.
func (l *leaderElector) Start(parent context.Context) bool {
	ctx, cancel := context.WithCancel(parent)
	l.mu.Lock()
	l.cancel = cancel
	l.done = make(chan struct{})
	l.mu.Unlock()

	acquired := l.tryAcquire(ctx)
	go l.loop(ctx)
	return acquired
}

// Stop releases the NATS KV lease (if held) so standby engines take over immediately.
func (l *leaderElector) Stop() {
	l.mu.Lock()
	cancel := l.cancel
	done := l.done
	wasLeader := l.isLeader
	l.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	if wasLeader && l.kv != nil {
		delCtx, delCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = l.kv.Delete(delCtx, l.lockKey)
		delCancel()
	}
}

func (l *leaderElector) IsLeader() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.isLeader
}

func (l *leaderElector) payload() []byte {
	raw, _ := json.Marshal(leaseRecord{
		EngineID:  l.engineID,
		Group:     l.group,
		Mediation: l.mediation,
		UpdatedAt: time.Now().UTC(),
	})
	return raw
}

func (l *leaderElector) canAttemptAcquire(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.isLeader && (l.nextRetryAt.IsZero() || !now.Before(l.nextRetryAt))
}

func (l *leaderElector) nextRetryDelay(now time.Time) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.isLeader || l.nextRetryAt.IsZero() {
		return 0
	}
	if !now.Before(l.nextRetryAt) {
		return 0
	}
	return l.nextRetryAt.Sub(now)
}

func (l *leaderElector) recordAcquireFailure(now time.Time) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	initial := l.retryInitial
	if initial <= 0 {
		initial = defaultAcquireBackoffInitial
	}
	maxDelay := l.retryMax
	if maxDelay < initial {
		maxDelay = initial
	}
	delay := l.retryDelay
	if delay <= 0 {
		delay = initial
	} else {
		delay *= 2
	}
	if delay > maxDelay {
		delay = maxDelay
	}
	l.retryDelay = delay
	l.nextRetryAt = now.Add(delay)
	return delay
}

func (l *leaderElector) tryAcquire(ctx context.Context) bool {
	if l.kv == nil || !l.canAttemptAcquire(time.Now()) {
		return false
	}
	rev, err := l.kv.Create(ctx, l.lockKey, l.payload())
	if err != nil {
		return false
	}

	if l.onAcquire != nil {
		if err := l.onAcquire(); err != nil {
			backoff := l.recordAcquireFailure(time.Now())
			l.logger.Error("singleton bundle failed to start after winning lease; releasing lock",
				"error", err, "retryIn", backoff)
			_ = l.kv.Delete(ctx, l.lockKey)
			return false
		}
	}

	l.mu.Lock()
	l.isLeader = true
	l.rev = rev
	l.retryDelay = 0
	l.nextRetryAt = time.Time{}
	l.mu.Unlock()

	l.logger.Info("acquired singleton leadership", "rev", rev)
	return true
}

func (l *leaderElector) renew(ctx context.Context) bool {
	l.mu.Lock()
	rev := l.rev
	l.mu.Unlock()

	newRev, err := l.kv.Update(ctx, l.lockKey, l.payload(), rev)
	if err != nil {
		l.logger.Warn("lost singleton leadership during lease renewal", "error", err)
		l.mu.Lock()
		l.isLeader = false
		l.rev = 0
		l.mu.Unlock()
		if l.onRelease != nil {
			l.onRelease()
		}
		return false
	}

	l.mu.Lock()
	l.rev = newRev
	l.mu.Unlock()
	return true
}

func (l *leaderElector) loop(ctx context.Context) {
	defer close(l.done)

	var watcher jetstream.KeyWatcher
	if l.kv != nil {
		if kw, err := l.kv.Watch(ctx, l.lockKey, jetstream.UpdatesOnly()); err == nil {
			watcher = kw
			defer func() { _ = watcher.Stop() }()
		}
	}

	var watchCh <-chan jetstream.KeyValueEntry
	if watcher != nil {
		watchCh = watcher.Updates()
	}

	var (
		retryTimer *time.Timer
		retryCh    <-chan time.Time
	)
	stopRetryTimer := func() {
		if retryTimer != nil {
			if !retryTimer.Stop() {
				select {
				case <-retryTimer.C:
				default:
				}
			}
			retryTimer = nil
			retryCh = nil
		}
	}
	armRetryTimer := func() {
		stopRetryTimer()
		if delay := l.nextRetryDelay(time.Now()); delay > 0 {
			retryTimer = time.NewTimer(delay)
			retryCh = retryTimer.C
		}
	}
	defer stopRetryTimer()
	armRetryTimer()

	ticker := time.NewTicker(l.renewInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case entry, ok := <-watchCh:
			if !ok {
				watchCh = nil
				continue
			}
			if entry == nil {
				continue
			}
			op := entry.Operation()
			if (op == jetstream.KeyValueDelete || op == jetstream.KeyValuePurge) && l.canAttemptAcquire(time.Now()) {
				l.tryAcquire(ctx)
				armRetryTimer()
			}
		case <-retryCh:
			retryTimer = nil
			retryCh = nil
			if !l.IsLeader() && l.kv != nil {
				if _, err := l.kv.Get(ctx, l.lockKey); errors.Is(err, jetstream.ErrKeyNotFound) {
					l.tryAcquire(ctx)
					armRetryTimer()
				}
			}
		case <-ticker.C:
			if l.IsLeader() {
				l.renew(ctx)
			} else if l.canAttemptAcquire(time.Now()) {
				// Also detect expired keys if watch missed an event.
				if _, err := l.kv.Get(ctx, l.lockKey); errors.Is(err, jetstream.ErrKeyNotFound) {
					l.tryAcquire(ctx)
					armRetryTimer()
				}
			}
		}
	}
}
