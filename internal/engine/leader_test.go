package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/tranchida/siroq/internal/broker"
)

func TestEngineSingletonLeaderElectionAndFailover(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	b, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
		LockTTL:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	defer b.Close()

	eng1, err := New(Options{
		EngineID:           "ha-eng-1",
		Group:              "ha-group",
		WorkBaseDir:        t.TempDir(),
		Broker:             b,
		HeartbeatInterval:  200 * time.Millisecond,
		LeaseRenewInterval: 250 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	eng2, err := New(Options{
		EngineID:           "ha-eng-2",
		Group:              "ha-group",
		WorkBaseDir:        t.TempDir(),
		Broker:             b,
		HeartbeatInterval:  200 * time.Millisecond,
		LeaseRenewInterval: 250 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := eng1.Start(ctx); err != nil {
		t.Fatal(err)
	}
	eng1Stopped := false
	defer func() {
		if !eng1Stopped {
			eng1.Stop()
		}
	}()
	if err := eng2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer eng2.Stop()

	// Deploy a singleton timer route to ha-group.
	singletonRoute := `- route:
    id: singleton-poll
    from:
      uri: "timer:ha-poll?period=250"
      steps:
        - setBody:
            constant: "ha-tick"
        - to: "mock:ha-out"
`
	b1 := buildTestBundle(t, "ha-poller", "1.0.0", singletonRoute, "")
	if err := b.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: "ha-poller",
		TargetGroup:   "ha-group",
		Version:       "1.0.0",
		DesiredState:  "DEPLOYED",
		Checksum:      b1.Checksum,
		Archive:       b1.Archive,
		UpdatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	// Wait until one engine is LEADER (RUNNING) and the other is STANDBY.
	var leader, standby *Engine
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		s1 := mediationStateOf(eng1, "ha-poller")
		s2 := mediationStateOf(eng2, "ha-poller")
		if s1 != nil && s2 != nil {
			if s1.State == "RUNNING" && s1.Role == "LEADER" && s2.State == "STANDBY" && s2.Role == "STANDBY" {
				leader, standby = eng1, eng2
				break
			}
			if s2.State == "RUNNING" && s2.Role == "LEADER" && s1.State == "STANDBY" && s1.Role == "STANDBY" {
				leader, standby = eng2, eng1
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leader == nil || standby == nil {
		t.Fatalf("expected 1 LEADER and 1 STANDBY; eng1=%+v eng2=%+v", eng1.Status().Mediations, eng2.Status().Mediations)
	}

	// Kill/stop the leader engine -> standby MUST automatically take over leadership!
	if leader == eng1 {
		eng1.Stop()
		eng1Stopped = true
	} else {
		eng2.Stop()
	}

	deadline = time.Now().Add(6 * time.Second)
	promoted := false
	for time.Now().Before(deadline) {
		st := mediationStateOf(standby, "ha-poller")
		if st != nil && st.State == "RUNNING" && st.Role == "LEADER" {
			promoted = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !promoted {
		t.Fatalf("standby engine failed to take over leadership after leader stop; status=%+v", standby.Status().Mediations)
	}
}

func mediationStateOf(eng *Engine, name string) *broker.MediationState {
	for _, m := range eng.Status().Mediations {
		if m.Name == name {
			cp := m
			return &cp
		}
	}
	return nil
}

func TestLeaderElectorAcquireFailureBackoffAndRecovery(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
		LockTTL:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	defer b.Close()

	var attempts atomic.Int32
	var shouldFail atomic.Bool
	shouldFail.Store(true)

	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	elector := newLeaderElector(
		b.LocksKV(),
		"backoff-group",
		"broken-med",
		"eng-backoff",
		500*time.Millisecond,
		func() error {
			attempts.Add(1)
			if shouldFail.Load() {
				return errors.New("stat /missing: no such file or directory")
			}
			return nil
		},
		func() {},
		discardLogger,
	)
	elector.retryInitial = 120 * time.Millisecond
	elector.retryMax = 480 * time.Millisecond

	if elector.Start(ctx) {
		t.Fatal("expected initial acquisition to fail while onAcquire returns error")
	}
	defer elector.Stop()

	// Without backoff, self-induced KeyValueDelete events would spin hundreds of times in 250ms.
	// With initial backoff 120ms -> 240ms, at most 3 attempts can occur in 250ms.
	time.Sleep(250 * time.Millisecond)
	gotAttempts := attempts.Load()
	if gotAttempts > 4 {
		t.Fatalf("leaderElector spun without backoff: got %d attempts in 250ms, want <= 4", gotAttempts)
	}
	if elector.IsLeader() {
		t.Fatal("expected elector not to hold leadership while onAcquire fails")
	}

	// Once the underlying issue resolves, elector must acquire leadership on the next retry.
	shouldFail.Store(false)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if elector.IsLeader() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !elector.IsLeader() {
		t.Fatalf("expected elector to recover leadership after onAcquire succeeds (attempts=%d)", attempts.Load())
	}
}

func TestEngineSingletonFileMissingDirBackoffAndAutoRecovery(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	b, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
		LockTTL:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	defer b.Close()

	eng, err := New(Options{
		EngineID:           "file-eng-1",
		Group:              "file-group",
		WorkBaseDir:        t.TempDir(),
		Broker:             b,
		HeartbeatInterval:  150 * time.Millisecond,
		LeaseRenewInterval: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer eng.Stop()

	missingDir := filepath.Join(t.TempDir(), "not-created-yet")
	fileRoute := fmt.Sprintf(`- route:
    id: watch-missing
    from:
      uri: "file:%s"
      steps:
        - to: "mock:file-out"
`, missingDir)

	bundleObj := buildTestBundle(t, "file-watcher", "1.0.0", fileRoute, "")
	if err := b.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: "file-watcher",
		TargetGroup:   "file-group",
		Version:       "1.0.0",
		DesiredState:  "DEPLOYED",
		Checksum:      bundleObj.Checksum,
		Archive:       bundleObj.Archive,
		UpdatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	// Verify the engine reports FAILED with the missing-dir error instead of silent STANDBY.
	deadline := time.Now().Add(4 * time.Second)
	var failedState *broker.MediationState
	for time.Now().Before(deadline) {
		st := mediationStateOf(eng, "file-watcher")
		if st != nil && st.State == "FAILED" && strings.Contains(st.LastError, "no such file or directory") {
			failedState = st
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if failedState == nil {
		t.Fatalf("expected FAILED state with missing directory error; status=%+v", eng.Status().Mediations)
	}

	// Create the missing directory -> engine must auto-recover to RUNNING / LEADER with cleared LastError.
	if err := os.MkdirAll(missingDir, 0o755); err != nil {
		t.Fatal(err)
	}

	deadline = time.Now().Add(6 * time.Second)
	recovered := false
	for time.Now().Before(deadline) {
		st := mediationStateOf(eng, "file-watcher")
		if st != nil && st.State == "RUNNING" && st.Role == "LEADER" && st.LastError == "" {
			recovered = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !recovered {
		t.Fatalf("expected file-watcher to auto-recover to RUNNING/LEADER after dir creation; status=%+v", eng.Status().Mediations)
	}
}

func TestEngineAggregateWithNATSKVRepository(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	b, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
		LockTTL:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("broker.Open() error = %v", err)
	}
	defer b.Close()

	eng, err := New(Options{
		EngineID:           "agg-eng-1",
		Group:              "agg-group",
		WorkBaseDir:        t.TempDir(),
		Broker:             b,
		HeartbeatInterval:  150 * time.Millisecond,
		LeaseRenewInterval: 250 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer eng.Stop()

	aggRoute := `- route:
    id: agg-pairs
    from:
      uri: "nats-js:siroq.msg.pairs.in?stream=SIROQ_MSG&durable=pairs-worker"
      steps:
        - aggregate:
            correlationExpression:
              simple: "${header.X-Pair-Key}"
            completionSize: 2
            completionTimeout: 5s
            aggregationStrategy: groupedMessage
            aggregationRepository: nats-kv
            steps:
              - marshal:
                  json: {}
              - to: "nats-js:siroq.msg.pairs.out?stream=SIROQ_MSG"
`
	bundleObj := buildTestBundle(t, "pairs-agg", "1.0.0", aggRoute, "")
	if err := b.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: "pairs-agg",
		TargetGroup:   "agg-group",
		Version:       "1.0.0",
		DesiredState:  "DEPLOYED",
		Checksum:      bundleObj.Checksum,
		Archive:       bundleObj.Archive,
		UpdatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := mediationStateOf(eng, "pairs-agg")
		if st != nil && st.State == "RUNNING" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if st := mediationStateOf(eng, "pairs-agg"); st == nil || st.State != "RUNNING" {
		t.Fatalf("pairs-agg did not reach RUNNING; status=%+v", eng.Status().Mediations)
	}

	// Publish first half of pair -> persisted in siroq_aggregations KV.
	pub := func(key, typ, body string) {
		t.Helper()
		msg := &natsMsgHelper{key: key, typ: typ, body: body}
		if err := publishTestPair(b, msg); err != nil {
			t.Fatal(err)
		}
	}
	pub("doc-42", "xml", "<doc>42</doc>")

	// Wait until the pending group appears in siroq_aggregations KV.
	kvDeadline := time.Now().Add(4 * time.Second)
	foundKV := false
	for time.Now().Before(kvDeadline) {
		lister, lErr := b.AggregationsKV().ListKeysFiltered(ctx, "pairs-agg.*")
		if lErr == nil {
			for range lister.Keys() {
				foundKV = true
			}
			_ = lister.Stop()
			if foundKV {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !foundKV {
		t.Fatal("expected pending aggregation group to be persisted in siroq_aggregations KV")
	}

	// Publish second half -> combined JSON published to siroq.msg.pairs.out!
	pub("doc-42", "pdf", "JVBERi0x")

	outDeadline := time.Now().Add(5 * time.Second)
	var outMsgs []broker.DLQMessage
	for time.Now().Before(outDeadline) {
		outMsgs, _ = b.ListStreamMessages(ctx, broker.StreamMessages, "siroq.msg.pairs.out", 10)
		if len(outMsgs) >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(outMsgs) != 1 {
		t.Fatalf("expected 1 combined message on siroq.msg.pairs.out, got %d", len(outMsgs))
	}
	// nats-js delivers message bodies as []byte, which marshal:json encodes as base64:
	// "<doc>42</doc>" -> "PGRvYz40MjwvZG9jPg==", "JVBERi0x" -> "SlZCRVJpMHg=".
	bodyStr := string(outMsgs[0].Body)
	if !strings.Contains(bodyStr, "PGRvYz40MjwvZG9jPg==") || !strings.Contains(bodyStr, "SlZCRVJpMHg=") {
		t.Fatalf("unexpected combined payload: %s", bodyStr)
	}
	if !strings.Contains(bodyStr, `"X-Pair-Type":"xml"`) || !strings.Contains(bodyStr, `"X-Pair-Type":"pdf"`) {
		t.Fatalf("combined payload missing headers: %s", bodyStr)
	}
}

type natsMsgHelper struct {
	key  string
	typ  string
	body string
}

func publishTestPair(b *broker.Broker, m *natsMsgHelper) error {
	msg := nats.NewMsg("siroq.msg.pairs.in")
	msg.Data = []byte(m.body)
	msg.Header.Set("X-Pair-Key", m.key)
	msg.Header.Set("X-Pair-Type", m.typ)
	return b.Conn().PublishMsg(msg)
}
