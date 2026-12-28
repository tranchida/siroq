package broker

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go"
)

func TestTransferStreamMessageCopyAndMove(t *testing.T) {
	ctx := context.Background()
	b, err := Open(ctx, Options{
		Embedded: true,
		StoreDir: t.TempDir(),
		Port:     -1,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Seed a message in SIROQ_DLQ with a Nats-Msg-Id header.
	hdr := nats.Header{}
	hdr.Set("Nats-Msg-Id", "dedup-123")
	hdr.Set("X-Siroq-Correlation-Id", "corr-transfer-1")
	hdr.Set("X-DLQ-Original-Subject", "siroq.msg.orders.in")
	if err := b.PublishDLQ(ctx, "siroq.dlq.orders.process", hdr, []byte(`{"orderId":"42"}`)); err != nil {
		t.Fatalf("PublishDLQ() error = %v", err)
	}

	// 1. Copy from SIROQ_DLQ#1 -> SIROQ_MSG (siroq.msg.orders.retry).
	copyRes, err := b.TransferStreamMessage(ctx, TransferMessageRequest{
		SourceStream:  StreamDLQ,
		Sequence:      1,
		TargetSubject: "siroq.msg.orders.retry",
		Move:          false,
		Actor:         "ops-user",
		Reason:        "duplicate for staging check",
	})
	if err != nil {
		t.Fatalf("Copy TransferStreamMessage() error = %v", err)
	}
	if copyRes.Mode != "copy" || copyRes.DeletedSource || copyRes.TargetStream != StreamMessages || copyRes.TargetSeq != 1 {
		t.Fatalf("unexpected copy result: %+v", copyRes)
	}

	// Source must still exist in SIROQ_DLQ.
	if _, err := b.GetStreamMessage(ctx, StreamDLQ, 1); err != nil {
		t.Fatalf("expected source message to remain after copy, got %v", err)
	}
	// Destination must have preserved correlation ID, stripped Nats-Msg-Id, and recorded transfer metadata.
	copied, err := b.GetStreamMessage(ctx, StreamMessages, copyRes.TargetSeq)
	if err != nil {
		t.Fatalf("GetStreamMessage(target) error = %v", err)
	}
	if string(copied.Body) != `{"orderId":"42"}` {
		t.Fatalf("copied body = %q", string(copied.Body))
	}
	if copied.Headers["X-Siroq-Correlation-Id"] != "corr-transfer-1" ||
		copied.Headers["X-Siroq-Transfer-Mode"] != "copy" ||
		copied.Headers["X-Siroq-Transferred-From-Stream"] != StreamDLQ ||
		copied.Headers["X-Siroq-Transferred-By"] != "ops-user" {
		t.Fatalf("unexpected copied headers: %v", copied.Headers)
	}
	if _, hasMsgID := copied.Headers["Nats-Msg-Id"]; hasMsgID {
		t.Fatalf("expected Nats-Msg-Id to be stripped on transfer")
	}

	// 2. Move from SIROQ_DLQ#1 -> SIROQ_MSG (siroq.msg.orders.in) with optional body override.
	moveRes, err := b.TransferStreamMessage(ctx, TransferMessageRequest{
		SourceStream:    StreamDLQ,
		Sequence:        1,
		TargetSubject:   "siroq.msg.orders.in",
		Move:            true,
		Actor:           "ops-user",
		OverrideBody:    []byte(`{"orderId":"42","fixed":true}`),
		HasOverrideBody: true,
	})
	if err != nil {
		t.Fatalf("Move TransferStreamMessage() error = %v", err)
	}
	if moveRes.Mode != "move" || !moveRes.DeletedSource || moveRes.TargetStream != StreamMessages {
		t.Fatalf("unexpected move result: %+v", moveRes)
	}
	// Source must now be deleted.
	if _, err := b.GetStreamMessage(ctx, StreamDLQ, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after move, got %v", err)
	}
	moved, err := b.GetStreamMessage(ctx, StreamMessages, moveRes.TargetSeq)
	if err != nil {
		t.Fatalf("GetStreamMessage(moved) error = %v", err)
	}
	if string(moved.Body) != `{"orderId":"42","fixed":true}` || moved.Headers["X-Siroq-Transfer-Mode"] != "move" {
		t.Fatalf("unexpected moved message: body=%q headers=%v", string(moved.Body), moved.Headers)
	}

	// 3. Reject wildcard target subject without touching existing message.
	if _, err := b.TransferStreamMessage(ctx, TransferMessageRequest{
		SourceStream:  StreamMessages,
		Sequence:      moveRes.TargetSeq,
		TargetSubject: "siroq.msg.orders.>",
		Move:          true,
	}); err == nil {
		t.Fatal("expected wildcard target subject to fail")
	}
	if _, err := b.GetStreamMessage(ctx, StreamMessages, moveRes.TargetSeq); err != nil {
		t.Fatalf("source message should remain untouched after rejected move: %v", err)
	}
}
