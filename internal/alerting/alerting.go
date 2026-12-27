package alerting

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/smtp"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/store"
)

const (
	ConditionDLQDepth        = "dlq_depth"
	ConditionEngineOffline   = "engine_offline"
	ConditionMediationFailed = "mediation_failed"
	ConditionErrorRate       = "error_rate"
)

// ChannelConfig describes a notification destination attached to an AlertRule.
type ChannelConfig struct {
	Type string `json:"type"` // webhook | mail | telegram | webex

	// Webhook
	URL     string            `json:"url,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`

	// Mail (SMTP)
	SMTPAddr string   `json:"smtpAddr,omitempty"`
	SMTPUser string   `json:"smtpUser,omitempty"`
	SMTPPass string   `json:"smtpPass,omitempty"`
	From     string   `json:"from,omitempty"`
	To       []string `json:"to,omitempty"`

	// Telegram
	BotToken string `json:"botToken,omitempty"`
	ChatID   string `json:"chatId,omitempty"`
	APIBase  string `json:"apiBase,omitempty"` // optional override for testing

	// Webex
	WebexToken  string `json:"webexToken,omitempty"`
	WebexRoomID string `json:"webexRoomId,omitempty"`
}

// ThresholdConfig holds typed threshold parameters deserialized from AlertRule.ThresholdJSON.
type ThresholdConfig struct {
	MaxDLQ       uint64  `json:"maxDlq,omitempty"`
	MinEngines   int     `json:"minEngines,omitempty"`
	Group        string  `json:"group,omitempty"`
	ErrorRatePct float64 `json:"errorRatePct,omitempty"`
	MinSample    int64   `json:"minSample,omitempty"`
	WindowSec    int     `json:"windowSec,omitempty"`
}

// EngineConfig configures the lightweight Siroq alerting evaluator.
type EngineConfig struct {
	Store      store.Store
	Broker     *broker.Broker
	Interval   time.Duration
	HTTPClient *http.Client
	SendMail   func(addr string, a smtp.Auth, from string, to []string, msg []byte) error
	Logger     *slog.Logger
}

// Engine evaluates persisted AlertRules periodically with cooldown deduplication
// and dispatches notifications over Webhook, SMTP Mail, Telegram, and Webex.
type Engine struct {
	cfg        EngineConfig
	httpClient *http.Client
	sendMail   func(addr string, a smtp.Auth, from string, to []string, msg []byte) error
	logger     *slog.Logger

	mu        sync.Mutex
	lastFired map[string]time.Time // ruleID -> last triggered timestamp
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// NewEngine creates an Alerting Engine.
func NewEngine(cfg EngineConfig) (*Engine, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("alerting requires a non-nil store")
	}
	if cfg.Broker == nil {
		return nil, fmt.Errorf("alerting requires a non-nil broker")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 15 * time.Second
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	mailFn := cfg.SendMail
	if mailFn == nil {
		mailFn = smtp.SendMail
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Engine{
		cfg:        cfg,
		httpClient: hc,
		sendMail:   mailFn,
		logger:     logger.With("component", "alerting"),
		lastFired:  make(map[string]time.Time),
	}, nil
}

// Start launches the periodic alert evaluation loop.
func (e *Engine) Start(ctx context.Context) {
	runCtx, cancel := context.WithCancel(ctx)
	e.cancel = cancel
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(e.cfg.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				if _, err := e.EvaluateOnce(runCtx); err != nil {
					e.logger.Warn("alert evaluation cycle failed", "error", err)
				}
			}
		}
	}()
}

// Stop halts the background alert evaluation loop cleanly.
func (e *Engine) Stop() {
	if e.cancel != nil {
		e.cancel()
	}
	e.wg.Wait()
}

// EvaluateOnce evaluates all enabled AlertRules once, applying cooldown deduplication
// and dispatching notifications for any newly triggered alerts.
func (e *Engine) EvaluateOnce(ctx context.Context) ([]store.AlertEvent, error) {
	rules, err := e.cfg.Store.ListAlertRules(ctx)
	if err != nil {
		return nil, err
	}
	if len(rules) == 0 {
		return nil, nil
	}

	var triggered []store.AlertEvent
	now := time.Now().UTC()

	for _, rule := range rules {
		if !rule.Enabled {
			continue
		}
		if e.inCooldown(rule.ID, rule.CooldownSec, now) {
			continue
		}

		fired, severity, summary, payload := e.evaluateRule(ctx, rule, now)
		if !fired {
			continue
		}

		payloadBytes, _ := json.Marshal(payload)
		saved, err := e.cfg.Store.InsertAlertEvent(ctx, store.AlertEvent{
			RuleID:      rule.ID,
			Severity:    severity,
			Summary:     summary,
			PayloadJSON: string(payloadBytes),
			TriggeredAt: now,
		})
		if err != nil {
			e.logger.Error("persisting alert event failed", "rule", rule.Name, "error", err)
			continue
		}

		e.markFired(rule.ID, now)
		triggered = append(triggered, *saved)

		var channels []ChannelConfig
		if err := json.Unmarshal([]byte(rule.ChannelsJSON), &channels); err == nil {
			for _, ch := range channels {
				if err := e.dispatch(ctx, ch, rule, *saved); err != nil {
					e.logger.Warn("alert notification failed", "rule", rule.Name, "channel", ch.Type, "error", err)
				}
			}
		}
	}
	return triggered, nil
}

func (e *Engine) inCooldown(ruleID string, cooldownSec int, now time.Time) bool {
	if cooldownSec <= 0 {
		return false
	}
	e.mu.Lock()
	last, ok := e.lastFired[ruleID]
	e.mu.Unlock()
	return ok && now.Sub(last) < time.Duration(cooldownSec)*time.Second
}

func (e *Engine) markFired(ruleID string, now time.Time) {
	e.mu.Lock()
	e.lastFired[ruleID] = now
	e.mu.Unlock()
}

func (e *Engine) evaluateRule(ctx context.Context, rule store.AlertRule, now time.Time) (bool, string, string, map[string]any) {
	var th ThresholdConfig
	_ = json.Unmarshal([]byte(rule.ThresholdJSON), &th)

	switch rule.ConditionType {
	case ConditionDLQDepth:
		streams, err := e.cfg.Broker.ListStreams(ctx)
		if err != nil {
			return false, "", "", nil
		}
		var depth uint64
		for _, st := range streams {
			if st.Name == broker.StreamDLQ {
				depth = st.Messages
				break
			}
		}
		if depth > th.MaxDLQ {
			return true, "critical",
				fmt.Sprintf("[%s] SIROQ_DLQ depth is %d (threshold > %d)", rule.Name, depth, th.MaxDLQ),
				map[string]any{"dlqDepth": depth, "threshold": th.MaxDLQ}
		}

	case ConditionEngineOffline:
		engines, err := e.cfg.Broker.ListEngineStatuses(ctx)
		if err != nil {
			return false, "", "", nil
		}
		count := 0
		for _, eng := range engines {
			if th.Group == "" || eng.Group == th.Group {
				count++
			}
		}
		minReq := th.MinEngines
		if minReq <= 0 {
			minReq = 1
		}
		if count < minReq {
			return true, "critical",
				fmt.Sprintf("[%s] Connected engines=%d below minimum %d (group=%q)", rule.Name, count, minReq, th.Group),
				map[string]any{"connectedEngines": count, "minEngines": minReq, "group": th.Group}
		}

	case ConditionMediationFailed:
		engines, err := e.cfg.Broker.ListEngineStatuses(ctx)
		if err != nil {
			return false, "", "", nil
		}
		var failed []string
		for _, eng := range engines {
			for _, m := range eng.Mediations {
				if m.State == "FAILED" {
					failed = append(failed, fmt.Sprintf("%s@%s(%s)", m.Name, m.Version, eng.EngineID))
				}
			}
		}
		if len(failed) > 0 {
			return true, "critical",
				fmt.Sprintf("[%s] Failed mediations detected: %s", rule.Name, strings.Join(failed, ", ")),
				map[string]any{"failed": failed}
		}

	case ConditionErrorRate:
		windowSec := th.WindowSec
		if windowSec <= 0 {
			windowSec = 300
		}
		since := now.Add(-time.Duration(windowSec) * time.Second)
		all, err := e.cfg.Store.QueryAuditExchanges(ctx, store.AuditFilter{From: since, Limit: 1})
		if err != nil || all.Total == 0 {
			return false, "", "", nil
		}
		if th.MinSample > 0 && all.Total < th.MinSample {
			return false, "", "", nil
		}
		errs, _ := e.cfg.Store.QueryAuditExchanges(ctx, store.AuditFilter{From: since, Status: store.AuditStatusError, Limit: 1})
		dlqs, _ := e.cfg.Store.QueryAuditExchanges(ctx, store.AuditFilter{From: since, Status: store.AuditStatusDLQ, Limit: 1})
		bad := errs.Total + dlqs.Total
		ratePct := (float64(bad) / float64(all.Total)) * 100.0
		if ratePct > th.ErrorRatePct {
			return true, "warning",
				fmt.Sprintf("[%s] Error rate %.1f%% (%d/%d) exceeds %.1f%%", rule.Name, ratePct, bad, all.Total, th.ErrorRatePct),
				map[string]any{"errorRatePct": ratePct, "bad": bad, "total": all.Total}
		}
	}
	return false, "", "", nil
}

func (e *Engine) dispatch(ctx context.Context, ch ChannelConfig, rule store.AlertRule, evt store.AlertEvent) error {
	switch strings.ToLower(strings.TrimSpace(ch.Type)) {
	case "webhook":
		return e.sendWebhook(ctx, ch, rule, evt)
	case "mail", "smtp":
		return e.sendSMTP(ch, rule, evt)
	case "telegram":
		return e.sendTelegram(ctx, ch, evt)
	case "webex":
		return e.sendWebex(ctx, ch, evt)
	default:
		return fmt.Errorf("unsupported alert channel type %q", ch.Type)
	}
}

func (e *Engine) sendWebhook(ctx context.Context, ch ChannelConfig, rule store.AlertRule, evt store.AlertEvent) error {
	body, _ := json.Marshal(map[string]any{
		"source":      "siroq",
		"ruleId":      rule.ID,
		"ruleName":    rule.Name,
		"severity":    evt.Severity,
		"summary":     evt.Summary,
		"text":        evt.Summary, // Slack/Mattermost compatible
		"triggeredAt": evt.TriggeredAt.UTC().Format(time.RFC3339),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ch.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range ch.Headers {
		req.Header.Set(k, v)
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (e *Engine) sendSMTP(ch ChannelConfig, rule store.AlertRule, evt store.AlertEvent) error {
	if ch.SMTPAddr == "" || ch.From == "" || len(ch.To) == 0 {
		return fmt.Errorf("incomplete SMTP mail channel config")
	}
	var auth smtp.Auth
	if ch.SMTPUser != "" {
		host := ch.SMTPAddr
		if h, _, ok := strings.Cut(host, ":"); ok {
			host = h
		}
		auth = smtp.PlainAuth("", ch.SMTPUser, ch.SMTPPass, host)
	}
	msg := fmt.Sprintf("From: %s\r\nTo: %s\r\nSubject: [Siroq %s] %s\r\n\r\n%s\r\n",
		ch.From, strings.Join(ch.To, ", "), strings.ToUpper(evt.Severity), rule.Name, evt.Summary)
	return e.sendMail(ch.SMTPAddr, auth, ch.From, ch.To, []byte(msg))
}

func (e *Engine) sendTelegram(ctx context.Context, ch ChannelConfig, evt store.AlertEvent) error {
	base := strings.TrimRight(ch.APIBase, "/")
	if base == "" {
		base = "https://api.telegram.org"
	}
	endpoint := fmt.Sprintf("%s/bot%s/sendMessage", base, url.PathEscape(ch.BotToken))
	body, _ := json.Marshal(map[string]string{
		"chat_id": ch.ChatID,
		"text":    fmt.Sprintf("[Siroq %s] %s", strings.ToUpper(evt.Severity), evt.Summary),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("telegram returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (e *Engine) sendWebex(ctx context.Context, ch ChannelConfig, evt store.AlertEvent) error {
	base := strings.TrimRight(ch.APIBase, "/")
	if base == "" {
		base = "https://webexapis.com"
	}
	endpoint := base + "/v1/messages"
	body, _ := json.Marshal(map[string]string{
		"roomId":   ch.WebexRoomID,
		"markdown": fmt.Sprintf("**[Siroq %s]** %s", strings.ToUpper(evt.Severity), evt.Summary),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+ch.WebexToken)
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("webex returned HTTP %d", resp.StatusCode)
	}
	return nil
}
