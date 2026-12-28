package ui

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/a-h/templ"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// writeSSEEvent writes an RFC-compliant Server-Sent Event frame with multi-line
// HTML properly prefixed by "data: " on every line.
func writeSSEEvent(w io.Writer, flusher http.Flusher, eventName, payload string) error {
	clean := strings.ReplaceAll(payload, "\r\n", "\n")
	clean = strings.ReplaceAll(clean, "\r", "")

	var buf bytes.Buffer
	if eventName != "" {
		buf.WriteString("event: ")
		buf.WriteString(eventName)
		buf.WriteByte('\n')
	}
	for _, line := range strings.Split(clean, "\n") {
		buf.WriteString("data: ")
		buf.WriteString(line)
		buf.WriteByte('\n')
	}
	buf.WriteByte('\n')

	if _, err := w.Write(buf.Bytes()); err != nil {
		return err
	}
	if flusher != nil {
		flusher.Flush()
	}
	return nil
}

func renderComponentToString(ctx context.Context, c templ.Component) (string, error) {
	var buf bytes.Buffer
	if err := c.Render(ctx, &buf); err != nil {
		return "", err
	}
	return buf.String(), nil
}

// handleEventsStream serves real-time Server-Sent Events (HTMX hx-ext="sse")
// updating the Dashboard KPIs, live engine fleet, JetStream streams, and recent audit feed.
func (h *Handler) handleEventsStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	// Disable the HTTP server's WriteTimeout while idle; each snapshot write sets a
	// bounded deadline so half-open client sockets cannot wedge SSE goroutines.
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	ctx := r.Context()

	pushSnapshot := func() bool {
		snapCtx, snapCancel := context.WithTimeout(ctx, 5*time.Second)
		defer snapCancel()

		data, err := h.loadDashboardData(snapCtx)
		if err != nil {
			if ctx.Err() != nil {
				return false
			}
			h.logger.Warn("failed loading dashboard snapshot for SSE", "error", err)
			return true
		}

		fragments := []struct {
			event string
			comp  templ.Component
		}{
			{"dashboard-kpis", DashboardKPIs(data)},
			{"dashboard-engines", DashboardEnginesPanel(data.Engines)},
			{"dashboard-streams", DashboardStreamsPanel(data.Streams)},
			{"dashboard-audit", DashboardRecentAuditPanel(data.RecentAudit)},
			{"sse-heartbeat", SSEHeartbeatBadge(time.Now().UTC())},
		}

		_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()

		for _, f := range fragments {
			htmlStr, rErr := renderComponentToString(snapCtx, f.comp)
			if rErr != nil {
				continue
			}
			if err := writeSSEEvent(w, flusher, f.event, htmlStr); err != nil {
				return false
			}
		}
		return true
	}

	// Send immediate initial snapshot.
	if !pushSnapshot() {
		return
	}

	// Subscribe to NATS live triggers (audit, DLQ, engine heartbeats, bundle deployments).
	notifyCh := make(chan struct{}, 1)
	trigger := func() {
		select {
		case notifyCh <- struct{}{}:
		default:
		}
	}

	var subs []*nats.Subscription
	var watchers []jetstream.KeyWatcher
	if h.broker != nil {
		if nc := h.broker.Conn(); nc != nil {
			for _, subj := range []string{"siroq.audit.>", "siroq.dlq.>", "siroq.sys.events.>"} {
				if sub, err := nc.Subscribe(subj, func(_ *nats.Msg) { trigger() }); err == nil {
					subs = append(subs, sub)
				}
			}
		}
		if kv := h.broker.EnginesKV(); kv != nil {
			if kw, err := kv.WatchAll(ctx, jetstream.UpdatesOnly()); err == nil {
				watchers = append(watchers, kw)
				go drainWatcherSignals(ctx, kw, trigger)
			}
		}
		if kv := h.broker.BundlesKV(); kv != nil {
			if kw, err := kv.WatchAll(ctx, jetstream.UpdatesOnly()); err == nil {
				watchers = append(watchers, kw)
				go drainWatcherSignals(ctx, kw, trigger)
			}
		}
	}
	defer func() {
		for _, sub := range subs {
			_ = sub.Unsubscribe()
		}
		for _, kw := range watchers {
			_ = kw.Stop()
		}
	}()

	pollTicker := time.NewTicker(4 * time.Second)
	defer pollTicker.Stop()

	var debounceTimer *time.Timer
	var debounceCh <-chan time.Time
	defer func() {
		if debounceTimer != nil {
			debounceTimer.Stop()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-notifyCh:
			if debounceTimer == nil {
				debounceTimer = time.NewTimer(350 * time.Millisecond)
				debounceCh = debounceTimer.C
			}
		case <-debounceCh:
			debounceTimer = nil
			debounceCh = nil
			if !pushSnapshot() {
				return
			}
		case <-pollTicker.C:
			if !pushSnapshot() {
				return
			}
		}
	}
}

func drainWatcherSignals(ctx context.Context, kw jetstream.KeyWatcher, trigger func()) {
	for {
		select {
		case <-ctx.Done():
			return
		case entry, ok := <-kw.Updates():
			if !ok {
				return
			}
			if entry != nil {
				trigger()
			}
		}
	}
}

// writeHXToast sets the HX-Trigger header to fire a client-side toast notification.
func writeHXToast(w http.ResponseWriter, kind, message string) {
	escaped := strings.ReplaceAll(message, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	escaped = strings.ReplaceAll(escaped, "\n", " ")
	w.Header().Set("HX-Trigger", fmt.Sprintf(`{"siroqToast":{"kind":"%s","message":"%s"}}`, kind, escaped))
}
