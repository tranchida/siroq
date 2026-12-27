package engine

import (
	"context"
	"testing"
	"time"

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
