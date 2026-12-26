package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestEmbeddedBrokerTopologyAndKV(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	b, err := Open(ctx, Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	if b.ClientURL() == "" {
		t.Fatal("expected non-empty ClientURL")
	}

	for _, stream := range []string{StreamMessages, StreamDLQ, StreamAudit, StreamEvents} {
		if _, err := b.JetStream().Stream(ctx, stream); err != nil {
			t.Fatalf("stream %s not provisioned: %v", stream, err)
		}
	}

	dep := BundleDeployment{
		MediationName: "orders",
		TargetGroup:   "default",
		Version:       "1.0.0",
		DesiredState:  "DEPLOYED",
		Checksum:      "abc123",
		Archive:       []byte("zip-bytes"),
		UpdatedAt:     time.Now().UTC(),
	}
	if err := b.PutBundleDeployment(ctx, dep); err != nil {
		t.Fatalf("PutBundleDeployment() error = %v", err)
	}

	if err := b.PutEngineStatus(ctx, EngineStatus{
		EngineID:  "engine-1",
		Group:     "default",
		Version:   "0.1.0",
		StartedAt: time.Now().UTC(),
		LastSeen:  time.Now().UTC(),
		Mediations: []MediationState{
			{Name: "orders", Version: "1.0.0", State: "RUNNING"},
		},
	}); err != nil {
		t.Fatalf("PutEngineStatus() error = %v", err)
	}

	statuses, err := b.ListEngineStatuses(ctx)
	if err != nil {
		t.Fatalf("ListEngineStatuses() error = %v", err)
	}
	if len(statuses) != 1 || statuses[0].EngineID != "engine-1" {
		t.Fatalf("unexpected engine statuses: %+v", statuses)
	}
}

func TestSubjectHelpersAndSanitization(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		got  string
		want string
	}{
		{
			name: "audit normal",
			got:  AuditSubject("orders", "ingest"),
			want: "siroq.audit.v1.orders.ingest",
		},
		{
			name: "audit sanitized",
			got:  AuditSubject("orders.v1 api", "route*1>a/b\\c\t\n\x00\x7f"),
			want: "siroq.audit.v1.orders_v1_api.route_1_a_b_c____",
		},
		{
			name: "audit fallback unknown",
			got:  AuditSubject("", "   "),
			want: "siroq.audit.v1.unknown.unknown",
		},
		{
			name: "dlq sanitized",
			got:  DLQSubject("billing.eu", "step>1"),
			want: "siroq.dlq.billing_eu.step_1",
		},
		{
			name: "dlq fallback unknown",
			got:  DLQSubject("\t", ""),
			want: "siroq.dlq.unknown.unknown",
		},
		{
			name: "group replay",
			got:  GroupReplaySubject("eu.west/1"),
			want: "siroq.ctrl.group.eu_west_1.replay",
		},
		{
			name: "engine replay",
			got:  EngineReplaySubject("eng*1>node"),
			want: "siroq.ctrl.engine.eng_1_node.replay",
		},
		{
			name: "group and engine fallback",
			got:  GroupReplaySubject("") + "|" + EngineReplaySubject("  "),
			want: "siroq.ctrl.group.unknown.replay|siroq.ctrl.engine.unknown.replay",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Fatalf("got %q, want %q", tc.got, tc.want)
			}
		})
	}
}

func TestPayloadObjectStoreHelpers(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	b, err := Open(ctx, Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	if _, err := b.GetPayload(ctx, "missing-key"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetPayload(missing) error = %v, want ErrNotFound", err)
	}
	if err := b.DeletePayload(ctx, "missing-key"); err != nil {
		t.Fatalf("DeletePayload(missing) error = %v, want nil", err)
	}

	payload := []byte(`{"large":"payload","bytes":[1,2,3]}`)
	if err := b.PutPayload(ctx, "ex-1.in", payload); err != nil {
		t.Fatalf("PutPayload() error = %v", err)
	}

	got, err := b.GetPayload(ctx, "ex-1.in")
	if err != nil {
		t.Fatalf("GetPayload() error = %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("GetPayload() = %q, want %q", got, payload)
	}

	if err := b.DeletePayload(ctx, "ex-1.in"); err != nil {
		t.Fatalf("DeletePayload() error = %v", err)
	}
	if _, err := b.GetPayload(ctx, "ex-1.in"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetPayload(after delete) error = %v, want ErrNotFound", err)
	}
}

func TestDLQPublishListGetDeleteAndPurge(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	b, err := Open(ctx, Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Empty DLQ returns empty slice.
	empty, err := b.ListDLQMessages(ctx, "", 0)
	if err != nil {
		t.Fatalf("ListDLQMessages(empty) error = %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("expected 0 DLQ messages, got %d", len(empty))
	}

	// Publish 3 messages across 2 mediations/routes.
	h1 := nats.Header{
		"X-Siroq-Mediation":      []string{"orders"},
		"X-Siroq-Route-Id":       []string{"r1"},
		"X-Siroq-Exchange-Id":    []string{"ex-1"},
		"X-Siroq-Correlation-Id": []string{"corr-1"},
		"X-DLQ-Error":            []string{"boom-1"},
		"X-DLQ-Delivery-Count":   []string{"3"},
	}
	if err := b.PublishDLQ(ctx, DLQSubject("orders", "r1"), h1, []byte("body-1")); err != nil {
		t.Fatalf("PublishDLQ(1) error = %v", err)
	}

	// Message 2 omits mediation/route headers to verify subject fallback extraction.
	h2 := nats.Header{
		"X-Siroq-Exchange-Id": []string{"ex-2"},
		"X-DLQ-Error":         []string{"boom-2"},
	}
	if err := b.PublishDLQ(ctx, DLQSubject("billing", "r2"), h2, []byte("body-2")); err != nil {
		t.Fatalf("PublishDLQ(2) error = %v", err)
	}

	h3 := nats.Header{
		"X-Siroq-Mediation":   []string{"orders"},
		"X-Siroq-Route-Id":    []string{"r2"},
		"X-Siroq-Exchange-Id": []string{"ex-3"},
	}
	if err := b.PublishDLQ(ctx, DLQSubject("orders", "r2"), h3, []byte("body-3")); err != nil {
		t.Fatalf("PublishDLQ(3) error = %v", err)
	}

	// List all: newest-first (seq 3, 2, 1).
	all, err := b.ListDLQMessages(ctx, "", 50)
	if err != nil {
		t.Fatalf("ListDLQMessages(all) error = %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("expected 3 DLQ messages, got %d", len(all))
	}
	if all[0].Sequence != 3 || all[1].Sequence != 2 || all[2].Sequence != 1 {
		t.Fatalf("unexpected newest-first sequences: %d, %d, %d", all[0].Sequence, all[1].Sequence, all[2].Sequence)
	}
	if all[2].MediationName != "orders" || all[2].RouteID != "r1" || all[2].ExchangeID != "ex-1" ||
		all[2].CorrelationID != "corr-1" || all[2].Error != "boom-1" || all[2].DeliveryCount != 3 ||
		string(all[2].Body) != "body-1" || all[2].BodySize != 6 {
		t.Fatalf("unexpected DLQ message 1 fields: %+v", all[2])
	}
	if all[1].MediationName != "billing" || all[1].RouteID != "r2" || all[1].Error != "boom-2" {
		t.Fatalf("unexpected DLQ message 2 fallback fields: %+v", all[1])
	}

	// Wildcard subject filter: orders.* and siroq.dlq.*.r2
	ordersOnly, err := b.ListDLQMessages(ctx, "siroq.dlq.orders.>", 50)
	if err != nil {
		t.Fatalf("ListDLQMessages(orders.>) error = %v", err)
	}
	if len(ordersOnly) != 2 || ordersOnly[0].Sequence != 3 || ordersOnly[1].Sequence != 1 {
		t.Fatalf("unexpected orders filter results: %+v", ordersOnly)
	}

	r2Only, err := b.ListDLQMessages(ctx, "siroq.dlq.*.r2", 50)
	if err != nil {
		t.Fatalf("ListDLQMessages(*.r2) error = %v", err)
	}
	if len(r2Only) != 2 || r2Only[0].Sequence != 3 || r2Only[1].Sequence != 2 {
		t.Fatalf("unexpected r2 filter results: %+v", r2Only)
	}

	// Limit parameter.
	limited, err := b.ListDLQMessages(ctx, "", 1)
	if err != nil {
		t.Fatalf("ListDLQMessages(limit=1) error = %v", err)
	}
	if len(limited) != 1 || limited[0].Sequence != 3 {
		t.Fatalf("unexpected limited results: %+v", limited)
	}

	// GetDLQMessage found & missing.
	got2, err := b.GetDLQMessage(ctx, 2)
	if err != nil {
		t.Fatalf("GetDLQMessage(2) error = %v", err)
	}
	if string(got2.Body) != "body-2" {
		t.Fatalf("GetDLQMessage(2) body = %q, want body-2", got2.Body)
	}
	if _, err := b.GetDLQMessage(ctx, 999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetDLQMessage(999) error = %v, want ErrNotFound", err)
	}

	// Delete middle message (seq 2) -> creates gap, ListDLQMessages must skip gap cleanly.
	if err := b.DeleteDLQMessage(ctx, 2); err != nil {
		t.Fatalf("DeleteDLQMessage(2) error = %v", err)
	}
	if err := b.DeleteDLQMessage(ctx, 2); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteDLQMessage(2 again) error = %v, want ErrNotFound", err)
	}
	if err := b.DeleteDLQMessage(ctx, 999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteDLQMessage(999) error = %v, want ErrNotFound", err)
	}

	afterDelete, err := b.ListDLQMessages(ctx, "", 50)
	if err != nil {
		t.Fatalf("ListDLQMessages(after delete) error = %v", err)
	}
	if len(afterDelete) != 2 || afterDelete[0].Sequence != 3 || afterDelete[1].Sequence != 1 {
		t.Fatalf("unexpected messages after gap delete: %+v", afterDelete)
	}

	// PurgeDLQ with subject filter removes only matching subject.
	if err := b.PurgeDLQ(ctx, "siroq.dlq.orders.r1"); err != nil {
		t.Fatalf("PurgeDLQ(subject) error = %v", err)
	}
	afterSubjectPurge, err := b.ListDLQMessages(ctx, "", 50)
	if err != nil {
		t.Fatalf("ListDLQMessages(after subject purge) error = %v", err)
	}
	if len(afterSubjectPurge) != 1 || afterSubjectPurge[0].Sequence != 3 {
		t.Fatalf("unexpected messages after subject purge: %+v", afterSubjectPurge)
	}

	// PurgeDLQ empty removes remaining messages.
	if err := b.PurgeDLQ(ctx, ""); err != nil {
		t.Fatalf("PurgeDLQ(all) error = %v", err)
	}
	afterFullPurge, err := b.ListDLQMessages(ctx, "", 50)
	if err != nil {
		t.Fatalf("ListDLQMessages(after full purge) error = %v", err)
	}
	if len(afterFullPurge) != 0 {
		t.Fatalf("expected 0 messages after full purge, got %d", len(afterFullPurge))
	}
}

func TestRequestReplayAndRequestEngineReplayRPC(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	b, err := Open(ctx, Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	groupSub, err := b.Conn().QueueSubscribe(GroupReplaySubject("default"), "siroq-replay-default", func(msg *nats.Msg) {
		var cmd ReplayCommand
		if err := json.Unmarshal(msg.Data, &cmd); err != nil {
			t.Errorf("unmarshal group replay cmd: %v", err)
			return
		}
		res := ReplayResult{
			ExchangeID:    "new-ex-group",
			CorrelationID: cmd.CorrelationID,
			EngineID:      "eng-1",
			MediationName: cmd.MediationName,
			RouteID:       cmd.RouteID,
			Status:        "OK",
			DurationMs:    12,
		}
		raw, _ := json.Marshal(res)
		_ = msg.Respond(raw)
	})
	if err != nil {
		t.Fatalf("QueueSubscribe(group) error = %v", err)
	}
	defer groupSub.Unsubscribe()

	engineSub, err := b.Conn().Subscribe(EngineReplaySubject("eng-2"), func(msg *nats.Msg) {
		var cmd ReplayCommand
		if err := json.Unmarshal(msg.Data, &cmd); err != nil {
			t.Errorf("unmarshal engine replay cmd: %v", err)
			return
		}
		res := ReplayResult{
			ExchangeID:    "new-ex-engine",
			CorrelationID: cmd.CorrelationID,
			EngineID:      "eng-2",
			MediationName: cmd.MediationName,
			RouteID:       cmd.RouteID,
			Status:        "ERROR",
			Error:         "validation failed",
			DurationMs:    5,
		}
		raw, _ := json.Marshal(res)
		_ = msg.Respond(raw)
	})
	if err != nil {
		t.Fatalf("Subscribe(engine) error = %v", err)
	}
	defer engineSub.Unsubscribe()

	if err := b.Conn().Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	groupRes, err := b.RequestReplay(ctx, "default", ReplayCommand{
		MediationName:    "orders",
		RouteID:          "ingest",
		CorrelationID:    "corr-10",
		ParentExchangeID: "ex-10",
		ReplayedBy:       "alice",
		Body:             []byte(`{"id":1}`),
	})
	if err != nil {
		t.Fatalf("RequestReplay() error = %v", err)
	}
	if groupRes.ExchangeID != "new-ex-group" || groupRes.Status != "OK" || groupRes.EngineID != "eng-1" {
		t.Fatalf("unexpected group replay result: %+v", groupRes)
	}

	engineRes, err := b.RequestEngineReplay(ctx, "eng-2", ReplayCommand{
		MediationName: "orders",
		RouteID:       "ingest",
		CorrelationID: "corr-11",
	})
	if err != nil {
		t.Fatalf("RequestEngineReplay() error = %v", err)
	}
	if engineRes.ExchangeID != "new-ex-engine" || engineRes.Status != "ERROR" || engineRes.Error != "validation failed" {
		t.Fatalf("unexpected engine replay result: %+v", engineRes)
	}
}
