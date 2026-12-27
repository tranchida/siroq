package alerting_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/smtp"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/tranchida/siroq/internal/alerting"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/sqlite"
)

func TestAlertingAllChannelsAndCooldown(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dir := t.TempDir()

	brk, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: filepath.Join(dir, "nats"),
		Port:     -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer brk.Close()

	st, err := sqlite.Open(ctx, filepath.Join(dir, "alerts.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	// Seed 2 messages into SIROQ_DLQ to breach threshold > 1.
	_ = brk.PublishDLQ(ctx, "siroq.dlq.orders.ingest", nil, []byte("m1"))
	_ = brk.PublishDLQ(ctx, "siroq.dlq.orders.ingest", nil, []byte("m2"))

	var webhookHits, telegramHits, webexHits, mailHits atomic.Int32
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/webhook":
			webhookHits.Add(1)
		case "/bottg-token/sendMessage":
			telegramHits.Add(1)
		case "/v1/messages":
			webexHits.Add(1)
		default:
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer mockServer.Close()

	channels, _ := json.Marshal([]alerting.ChannelConfig{
		{Type: "webhook", URL: mockServer.URL + "/webhook"},
		{Type: "telegram", APIBase: mockServer.URL, BotToken: "tg-token", ChatID: "12345"},
		{Type: "webex", APIBase: mockServer.URL, WebexToken: "wx-token", WebexRoomID: "room-1"},
		{Type: "mail", SMTPAddr: "127.0.0.1:2525", From: "siroq@local", To: []string{"ops@local"}},
	})

	_, err = st.UpsertAlertRule(ctx, store.AlertRule{
		Name:          "dlq-spike",
		ConditionType: alerting.ConditionDLQDepth,
		ThresholdJSON: `{"maxDlq":1}`,
		ChannelsJSON:  string(channels),
		Enabled:       true,
		CooldownSec:   300,
	})
	if err != nil {
		t.Fatal(err)
	}

	eng, err := alerting.NewEngine(alerting.EngineConfig{
		Store:  st,
		Broker: brk,
		SendMail: func(string, smtp.Auth, string, []string, []byte) error {
			mailHits.Add(1)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// First evaluation triggers all 4 channels.
	evts, err := eng.EvaluateOnce(ctx)
	if err != nil {
		t.Fatalf("EvaluateOnce 1 error = %v", err)
	}
	if len(evts) != 1 {
		t.Fatalf("expected 1 alert event, got %d", len(evts))
	}
	if webhookHits.Load() != 1 || telegramHits.Load() != 1 || webexHits.Load() != 1 || mailHits.Load() != 1 {
		t.Fatalf("expected 1 hit per channel, got webhook=%d tg=%d webex=%d mail=%d",
			webhookHits.Load(), telegramHits.Load(), webexHits.Load(), mailHits.Load())
	}

	// Second evaluation immediately after must be suppressed by cooldown!
	evts2, err := eng.EvaluateOnce(ctx)
	if err != nil {
		t.Fatalf("EvaluateOnce 2 error = %v", err)
	}
	if len(evts2) != 0 {
		t.Fatalf("expected cooldown to suppress duplicate alert, got %d", len(evts2))
	}
}
