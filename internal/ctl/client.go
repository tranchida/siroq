package ctl

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/tranchida/siroq/internal/auth"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/gateway"
	"github.com/tranchida/siroq/internal/replay"
	"github.com/tranchida/siroq/internal/store"
)

// Client talks to the Siroq Control Plane REST API.
type Client struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
}

// LoginResult is returned by POST /api/v1/auth/login.
type LoginResult struct {
	Token string                `json:"token"`
	CSRF  string                `json:"csrf"`
	User  controlplane.UserView `json:"user"`
}

// NewClient constructs a Control Plane API client.
func NewClient(baseURL string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTPClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

// Status fetches global cluster status (mediations + live engines).
func (c *Client) Status(ctx context.Context) (*controlplane.StatusSummary, error) {
	var out controlplane.StatusSummary
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/status", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Deploy packs a directory (or reads a .zip archive) and deploys it to Siroq.
func (c *Client) Deploy(ctx context.Context, path string) (*controlplane.DeployResult, error) {
	archive, err := loadBundleBytes(path)
	if err != nil {
		return nil, err
	}
	var out controlplane.DeployResult
	if err := c.doBytes(ctx, http.MethodPost, "/api/v1/mediations/deploy", "application/zip", archive, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Validate dry-run validates a bundle directory or .zip archive against the Control Plane.
func (c *Client) Validate(ctx context.Context, path string) (map[string]any, error) {
	archive, err := loadBundleBytes(path)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := c.doBytes(ctx, http.MethodPost, "/api/v1/mediations/validate", "application/zip", archive, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// Rollback reverts a mediation to a previously deployed version.
func (c *Client) Rollback(ctx context.Context, name, version string) (*controlplane.DeployResult, error) {
	var out controlplane.DeployResult
	err := c.doJSON(
		ctx,
		http.MethodPost,
		"/api/v1/mediations/"+url.PathEscape(name)+"/rollback",
		map[string]string{"version": version},
		&out,
	)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// SetMediationState starts ("start") or stops ("stop") a mediation.
func (c *Client) SetMediationState(ctx context.Context, name, action string) (*store.Mediation, error) {
	var out store.Mediation
	err := c.doJSON(
		ctx,
		http.MethodPost,
		"/api/v1/mediations/"+url.PathEscape(name)+"/"+action,
		nil,
		&out,
	)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// DeleteMediation deletes a mediation and unloads it from engines.
func (c *Client) DeleteMediation(ctx context.Context, name string) error {
	return c.doJSON(ctx, http.MethodDelete, "/api/v1/mediations/"+url.PathEscape(name), nil, nil)
}

// ListMediations lists all registered mediations.
func (c *Client) ListMediations(ctx context.Context) ([]store.Mediation, error) {
	var resp struct {
		Mediations []store.Mediation `json:"mediations"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/mediations", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Mediations, nil
}

// ListVersions lists all stored versions of a mediation.
func (c *Client) ListVersions(ctx context.Context, name string) ([]store.MediationVersion, error) {
	var resp struct {
		Versions []store.MediationVersion `json:"versions"`
	}
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/mediations/"+url.PathEscape(name)+"/versions", nil, &resp)
	if err != nil {
		return nil, err
	}
	return resp.Versions, nil
}

// SetConfig creates or updates a property or secret.
func (c *Client) SetConfig(ctx context.Context, scope, key, value string, isSecret bool, desc string) (*controlplane.ConfigView, error) {
	var out controlplane.ConfigView
	err := c.doJSON(ctx, http.MethodPut, "/api/v1/config", map[string]any{
		"scope":       scope,
		"key":         key,
		"value":       value,
		"isSecret":    isSecret,
		"description": desc,
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// ListConfig lists configuration entries (secrets masked).
func (c *Client) ListConfig(ctx context.Context, scope string) ([]controlplane.ConfigView, error) {
	path := "/api/v1/config"
	if scope != "" {
		path += "?scope=" + url.QueryEscape(scope)
	}
	var resp struct {
		Entries []controlplane.ConfigView `json:"entries"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Entries, nil
}

// QueryAudit queries audited exchanges from /api/v1/audit.
func (c *Client) QueryAudit(ctx context.Context, filter store.AuditFilter) (*store.AuditPage, error) {
	v := url.Values{}
	if filter.CorrelationID != "" {
		v.Set("correlation_id", filter.CorrelationID)
	}
	if filter.ParentExchangeID != "" {
		v.Set("parent_exchange_id", filter.ParentExchangeID)
	}
	if filter.MediationName != "" {
		v.Set("mediation", filter.MediationName)
	}
	if filter.RouteID != "" {
		v.Set("route", filter.RouteID)
	}
	if filter.EngineID != "" {
		v.Set("engine_id", filter.EngineID)
	}
	if filter.SourceApp != "" {
		v.Set("source_app", filter.SourceApp)
	}
	if filter.MessageType != "" {
		v.Set("message_type", filter.MessageType)
	}
	if filter.Status != "" {
		v.Set("status", filter.Status)
	}
	if !filter.From.IsZero() {
		v.Set("from", filter.From.UTC().Format(time.RFC3339Nano))
	}
	if !filter.To.IsZero() {
		v.Set("to", filter.To.UTC().Format(time.RFC3339Nano))
	}
	if filter.HeaderKey != "" {
		v.Set("header_key", filter.HeaderKey)
	}
	if filter.HeaderValue != "" {
		v.Set("header_value", filter.HeaderValue)
	}
	if filter.Search != "" {
		v.Set("search", filter.Search)
	}
	if filter.Limit > 0 {
		v.Set("limit", strconv.Itoa(filter.Limit))
	}
	if filter.Offset > 0 {
		v.Set("offset", strconv.Itoa(filter.Offset))
	}

	path := "/api/v1/audit"
	if encoded := v.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var out store.AuditPage
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetAudit fetches a single audited exchange and its step history.
func (c *Client) GetAudit(ctx context.Context, id string) (*store.AuditExchange, error) {
	var out store.AuditExchange
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/audit/"+url.PathEscape(id), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetAuditPayload fetches the raw masked input or output payload bytes for an audited exchange.
func (c *Client) GetAuditPayload(ctx context.Context, id, side string) ([]byte, string, error) {
	path := "/api/v1/audit/" + url.PathEscape(id) + "/payload"
	if strings.TrimSpace(side) != "" {
		path += "?side=" + url.QueryEscape(side)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+path, nil)
	if err != nil {
		return nil, "", err
	}
	c.applyAuth(req)
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode >= 400 {
		return nil, "", parseAPIError(resp.StatusCode, respBytes)
	}
	return respBytes, resp.Header.Get("Content-Type"), nil
}

// ReplayAudit replays an audited exchange via POST /api/v1/audit/{id}/replay.
func (c *Client) ReplayAudit(ctx context.Context, id string, input controlplane.AuditReplayInput) (*broker.ReplayResult, error) {
	var out broker.ReplayResult
	if err := c.doJSON(ctx, http.MethodPost, "/api/v1/audit/"+url.PathEscape(id)+"/replay", input, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListDLQ inspects dead-lettered messages in SIROQ_DLQ.
func (c *Client) ListDLQ(ctx context.Context, subject string, limit int) ([]broker.DLQMessage, error) {
	v := url.Values{}
	if subject != "" {
		v.Set("subject", subject)
	}
	if limit > 0 {
		v.Set("limit", strconv.Itoa(limit))
	}
	path := "/api/v1/dlq"
	if encoded := v.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp struct {
		Messages []broker.DLQMessage `json:"messages"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Messages, nil
}

// GetDLQ retrieves a single message from SIROQ_DLQ by sequence number.
func (c *Client) GetDLQ(ctx context.Context, seq uint64) (*broker.DLQMessage, error) {
	var out broker.DLQMessage
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/dlq/"+strconv.FormatUint(seq, 10), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ReplayDLQ replays a single DLQ message via POST /api/v1/dlq/{seq}/replay.
func (c *Client) ReplayDLQ(ctx context.Context, seq uint64, input controlplane.DLQReplayInput) (*broker.ReplayResult, error) {
	var out broker.ReplayResult
	path := "/api/v1/dlq/" + strconv.FormatUint(seq, 10) + "/replay"
	if err := c.doJSON(ctx, http.MethodPost, path, input, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ReplayDLQBatch replays matching DLQ messages via POST /api/v1/dlq/replay-batch.
func (c *Client) ReplayDLQBatch(ctx context.Context, req replay.DLQBatchReplayRequest) (*replay.DLQBatchReplayResult, error) {
	var out replay.DLQBatchReplayResult
	if err := c.doJSON(ctx, http.MethodPost, "/api/v1/dlq/replay-batch", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// DeleteDLQ deletes a single DLQ message by sequence number.
func (c *Client) DeleteDLQ(ctx context.Context, seq uint64) error {
	return c.doJSON(ctx, http.MethodDelete, "/api/v1/dlq/"+strconv.FormatUint(seq, 10), nil, nil)
}

// PurgeDLQ removes all or subject-matching messages from SIROQ_DLQ.
func (c *Client) PurgeDLQ(ctx context.Context, subject string) error {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/dlq/purge", controlplane.DLQPurgeInput{Subject: subject}, nil)
}

// ListStreams lists Siroq JetStream streams and message counts.
func (c *Client) ListStreams(ctx context.Context) ([]broker.StreamInfo, error) {
	var resp struct {
		Streams []broker.StreamInfo `json:"streams"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/streams", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Streams, nil
}

// ListStreamMessages lists messages from a specific JetStream stream.
func (c *Client) ListStreamMessages(ctx context.Context, streamName, subject string, limit int) ([]broker.DLQMessage, error) {
	v := url.Values{}
	if subject != "" {
		v.Set("subject", subject)
	}
	if limit > 0 {
		v.Set("limit", strconv.Itoa(limit))
	}
	path := "/api/v1/streams/" + url.PathEscape(streamName) + "/messages"
	if encoded := v.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp struct {
		Messages []broker.DLQMessage `json:"messages"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Messages, nil
}

// GetStreamMessage retrieves a single message from any JetStream stream.
func (c *Client) GetStreamMessage(ctx context.Context, streamName string, seq uint64) (*broker.DLQMessage, error) {
	var out broker.DLQMessage
	path := "/api/v1/streams/" + url.PathEscape(streamName) + "/messages/" + strconv.FormatUint(seq, 10)
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CopyStreamMessage copies a message from streamName/seq to a target queue subject.
func (c *Client) CopyStreamMessage(ctx context.Context, streamName string, seq uint64, input controlplane.StreamTransferInput) (*broker.TransferMessageResult, error) {
	var out broker.TransferMessageResult
	path := "/api/v1/streams/" + url.PathEscape(streamName) + "/messages/" + strconv.FormatUint(seq, 10) + "/copy"
	if err := c.doJSON(ctx, http.MethodPost, path, input, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// MoveStreamMessage moves a message from streamName/seq to a target queue subject (deletes source after ACK).
func (c *Client) MoveStreamMessage(ctx context.Context, streamName string, seq uint64, input controlplane.StreamTransferInput) (*broker.TransferMessageResult, error) {
	var out broker.TransferMessageResult
	path := "/api/v1/streams/" + url.PathEscape(streamName) + "/messages/" + strconv.FormatUint(seq, 10) + "/move"
	if err := c.doJSON(ctx, http.MethodPost, path, input, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// DeleteStreamMessage deletes a message from any JetStream stream by sequence.
func (c *Client) DeleteStreamMessage(ctx context.Context, streamName string, seq uint64) error {
	path := "/api/v1/streams/" + url.PathEscape(streamName) + "/messages/" + strconv.FormatUint(seq, 10)
	return c.doJSON(ctx, http.MethodDelete, path, nil, nil)
}

// WaitUntilRunning polls /api/v1/status until at least one engine reports name@version RUNNING.
func (c *Client) WaitUntilRunning(ctx context.Context, name, version string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		st, err := c.Status(ctx)
		if err == nil {
			for _, eng := range st.Engines {
				for _, m := range eng.Mediations {
					if m.Name == name && m.Version == version && m.State == "RUNNING" {
						return nil
					}
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return fmt.Errorf("timed out waiting for %s@%s to become RUNNING on an engine", name, version)
}

// CreateSDKKey mints a scoped SDK API key on the Control Plane.
func (c *Client) CreateSDKKey(ctx context.Context, p controlplane.CreateSDKKeyParams) (*controlplane.CreateSDKKeyResult, error) {
	var out controlplane.CreateSDKKeyResult
	if err := c.doJSON(ctx, http.MethodPost, "/api/v1/api-keys", p, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListSDKKeys lists active SDK API key policies.
func (c *Client) ListSDKKeys(ctx context.Context) ([]gateway.KeyPolicy, error) {
	var resp struct {
		Keys []gateway.KeyPolicy `json:"keys"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/api-keys", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Keys, nil
}

// RevokeSDKKey revokes an SDK API key by hash.
func (c *Client) RevokeSDKKey(ctx context.Context, keyHash string) error {
	return c.doJSON(ctx, http.MethodDelete, "/api/v1/api-keys/"+url.PathEscape(keyHash), nil, nil)
}

// Login authenticates with local username/password and returns a signed JWT + user profile.
func (c *Client) Login(ctx context.Context, username, password string) (*LoginResult, error) {
	var out LoginResult
	if err := c.doJSON(ctx, http.MethodPost, "/api/v1/auth/login", map[string]string{
		"username": username,
		"password": password,
	}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Me returns the authenticated principal's claims from /api/v1/auth/me.
func (c *Client) Me(ctx context.Context) (*auth.Claims, error) {
	var out auth.Claims
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/auth/me", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CreateUser creates or updates a Siroq RBAC user.
func (c *Client) CreateUser(ctx context.Context, p controlplane.CreateUserParams) (*controlplane.UserView, error) {
	var out controlplane.UserView
	if err := c.doJSON(ctx, http.MethodPost, "/api/v1/users", p, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListUsers lists all configured Siroq users.
func (c *Client) ListUsers(ctx context.Context) ([]controlplane.UserView, error) {
	var resp struct {
		Users []controlplane.UserView `json:"users"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/users", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Users, nil
}

// DeleteUser deletes a Siroq user by username.
func (c *Client) DeleteUser(ctx context.Context, username string) error {
	return c.doJSON(ctx, http.MethodDelete, "/api/v1/users/"+url.PathEscape(username), nil, nil)
}

// UpsertAlertRule creates or updates a native alerting rule.
func (c *Client) UpsertAlertRule(ctx context.Context, rule store.AlertRule) (*store.AlertRule, error) {
	var out store.AlertRule
	if err := c.doJSON(ctx, http.MethodPost, "/api/v1/alerts/rules", rule, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListAlertRules lists all native alerting rules.
func (c *Client) ListAlertRules(ctx context.Context) ([]store.AlertRule, error) {
	var resp struct {
		Rules []store.AlertRule `json:"rules"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/alerts/rules", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Rules, nil
}

// DeleteAlertRule deletes an alerting rule by ID.
func (c *Client) DeleteAlertRule(ctx context.Context, id string) error {
	return c.doJSON(ctx, http.MethodDelete, "/api/v1/alerts/rules/"+url.PathEscape(id), nil, nil)
}

// ListAlertEvents lists recent triggered alert events.
func (c *Client) ListAlertEvents(ctx context.Context, limit int) ([]store.AlertEvent, error) {
	path := "/api/v1/alerts/events"
	if limit > 0 {
		path += "?limit=" + strconv.Itoa(limit)
	}
	var resp struct {
		Events []store.AlertEvent `json:"events"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Events, nil
}

func (c *Client) applyAuth(req *http.Request) {
	if tok := strings.TrimSpace(c.Token); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
}

func loadBundleBytes(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", path, err)
	}
	if info.IsDir() {
		b, err := bundle.PackDirectory(path)
		if err != nil {
			return nil, err
		}
		return b.Archive, nil
	}
	return os.ReadFile(path)
}

func (c *Client) doJSON(ctx context.Context, method, path string, body any, out any) error {
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encoding request body: %w", err)
		}
	}
	return c.doBytes(ctx, method, path, "application/json", raw, out)
}

func (c *Client) doBytes(ctx context.Context, method, path, contentType string, body []byte, out any) error {
	var reader io.Reader
	if len(body) > 0 {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, reader)
	if err != nil {
		return err
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", contentType)
	}
	c.applyAuth(req)

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	if resp.StatusCode >= 400 {
		return parseAPIError(resp.StatusCode, respBytes)
	}

	if out != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return fmt.Errorf("decoding response: %w", err)
		}
	}
	return nil
}

func parseAPIError(statusCode int, respBytes []byte) error {
	var apiErr struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(respBytes, &apiErr) == nil && apiErr.Error != "" {
		return fmt.Errorf("API %d: %s", statusCode, apiErr.Error)
	}
	return fmt.Errorf("API %d: %s", statusCode, strings.TrimSpace(string(respBytes)))
}
