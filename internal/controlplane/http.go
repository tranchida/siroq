package controlplane

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/tranchida/siroq/internal/auth"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/replay"
	"github.com/tranchida/siroq/internal/store"
)

const maxJSONBodyBytes = 1 << 20 // 1 MiB

// AuditReplayInput is the HTTP request DTO for POST /api/v1/audit/{id}/replay.
type AuditReplayInput struct {
	ReplayedBy         string            `json:"replayedBy,omitempty"`
	Reason             string            `json:"reason,omitempty"`
	OverrideHeaders    map[string]string `json:"overrideHeaders,omitempty"`
	OverrideBody       *string           `json:"overrideBody,omitempty"`
	OverrideBodyBase64 string            `json:"overrideBodyBase64,omitempty"`
	TargetEngineID     string            `json:"targetEngineId,omitempty"`
}

// DLQReplayInput is the HTTP request DTO for POST /api/v1/dlq/{seq}/replay.
type DLQReplayInput struct {
	ReplayedBy         string            `json:"replayedBy,omitempty"`
	Reason             string            `json:"reason,omitempty"`
	OverrideHeaders    map[string]string `json:"overrideHeaders,omitempty"`
	OverrideBody       *string           `json:"overrideBody,omitempty"`
	OverrideBodyBase64 string            `json:"overrideBodyBase64,omitempty"`
	DeleteOnSuccess    *bool             `json:"deleteOnSuccess,omitempty"`
}

// DLQPurgeInput is the HTTP request DTO for POST /api/v1/dlq/purge.
type DLQPurgeInput struct {
	Subject string `json:"subject,omitempty"`
}

// StreamTransferInput is the HTTP request DTO for copying or moving a stream message.
type StreamTransferInput struct {
	TargetSubject      string            `json:"targetSubject"`
	Reason             string            `json:"reason,omitempty"`
	OverrideHeaders    map[string]string `json:"overrideHeaders,omitempty"`
	OverrideBody       *string           `json:"overrideBody,omitempty"`
	OverrideBodyBase64 string            `json:"overrideBodyBase64,omitempty"`
}

// HTTPHandler exposes the Control Plane REST API (/api/v1/...).
type HTTPHandler struct {
	svc     *Service
	version string
	logger  *slog.Logger
	mux     *http.ServeMux
}

// NewHTTPHandler wires all Control Plane REST endpoints.
func NewHTTPHandler(svc *Service, version string, logger *slog.Logger) *HTTPHandler {
	if logger == nil {
		logger = slog.Default()
	}
	if version == "" {
		version = "0.1.0-dev"
	}

	h := &HTTPHandler{
		svc:     svc,
		version: version,
		logger:  logger.With("component", "http"),
		mux:     http.NewServeMux(),
	}

	h.mux.HandleFunc("GET /healthz", h.handleHealth)
	h.mux.HandleFunc("GET /api/v1/status", h.handleStatus)
	h.mux.HandleFunc("GET /api/v1/engines", h.handleListEngines)

	h.mux.HandleFunc("POST /api/v1/auth/login", h.handleAuthLogin)
	h.mux.HandleFunc("POST /api/v1/auth/logout", h.handleAuthLogout)
	h.mux.HandleFunc("GET /api/v1/auth/me", h.handleAuthMe)
	h.mux.HandleFunc("GET /auth/oidc/login", h.handleOIDCLogin)
	h.mux.HandleFunc("GET /auth/oidc/callback", h.handleOIDCCallback)

	h.mux.HandleFunc("GET /api/v1/users", h.handleListUsers)
	h.mux.HandleFunc("POST /api/v1/users", h.handleCreateUser)
	h.mux.HandleFunc("DELETE /api/v1/users/{username}", h.handleDeleteUser)

	h.mux.HandleFunc("GET /api/v1/alerts/rules", h.handleListAlertRules)
	h.mux.HandleFunc("POST /api/v1/alerts/rules", h.handleUpsertAlertRule)
	h.mux.HandleFunc("DELETE /api/v1/alerts/rules/{id}", h.handleDeleteAlertRule)
	h.mux.HandleFunc("GET /api/v1/alerts/events", h.handleListAlertEvents)

	h.mux.HandleFunc("GET /api/v1/mediations", h.handleListMediations)
	h.mux.HandleFunc("POST /api/v1/mediations/deploy", h.handleDeployMediation)
	h.mux.HandleFunc("POST /api/v1/mediations/validate", h.handleValidateMediation)
	h.mux.HandleFunc("GET /api/v1/mediations/{name}", h.handleGetMediation)
	h.mux.HandleFunc("GET /api/v1/mediations/{name}/versions", h.handleListVersions)
	h.mux.HandleFunc("POST /api/v1/mediations/{name}/rollback", h.handleRollbackMediation)
	h.mux.HandleFunc("POST /api/v1/mediations/{name}/start", h.handleStartMediation)
	h.mux.HandleFunc("POST /api/v1/mediations/{name}/stop", h.handleStopMediation)
	h.mux.HandleFunc("DELETE /api/v1/mediations/{name}", h.handleDeleteMediation)

	h.mux.HandleFunc("GET /api/v1/config", h.handleListConfig)
	h.mux.HandleFunc("PUT /api/v1/config", h.handleSetConfig)
	h.mux.HandleFunc("DELETE /api/v1/config/{scope}/{key}", h.handleDeleteConfig)

	h.mux.HandleFunc("GET /api/v1/api-keys", h.handleListSDKKeys)
	h.mux.HandleFunc("POST /api/v1/api-keys", h.handleCreateSDKKey)
	h.mux.HandleFunc("DELETE /api/v1/api-keys/{hash}", h.handleRevokeSDKKey)

	h.mux.HandleFunc("GET /api/v1/audit", h.handleQueryAudit)
	h.mux.HandleFunc("GET /api/v1/audit/{id}", h.handleGetAudit)
	h.mux.HandleFunc("GET /api/v1/audit/{id}/payload", h.handleGetAuditPayload)
	h.mux.HandleFunc("POST /api/v1/audit/{id}/replay", h.handleReplayAudit)

	h.mux.HandleFunc("GET /api/v1/dlq", h.handleListDLQ)
	h.mux.HandleFunc("GET /api/v1/dlq/{seq}", h.handleGetDLQ)
	h.mux.HandleFunc("POST /api/v1/dlq/{seq}/replay", h.handleReplayDLQ)
	h.mux.HandleFunc("POST /api/v1/dlq/replay-batch", h.handleReplayDLQBatch)
	h.mux.HandleFunc("DELETE /api/v1/dlq/{seq}", h.handleDeleteDLQ)
	h.mux.HandleFunc("POST /api/v1/dlq/purge", h.handlePurgeDLQ)

	h.mux.HandleFunc("GET /api/v1/streams", h.handleListStreams)
	h.mux.HandleFunc("GET /api/v1/streams/{stream}/messages", h.handleListStreamMessages)
	h.mux.HandleFunc("GET /api/v1/streams/{stream}/messages/{seq}", h.handleGetStreamMessage)
	h.mux.HandleFunc("DELETE /api/v1/streams/{stream}/messages/{seq}", h.handleDeleteStreamMessage)
	h.mux.HandleFunc("POST /api/v1/streams/{stream}/messages/{seq}/copy", h.handleCopyStreamMessage)
	h.mux.HandleFunc("POST /api/v1/streams/{stream}/messages/{seq}/move", h.handleMoveStreamMessage)

	return h
}

func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	h.mux.ServeHTTP(w, r)
}

func (h *HTTPHandler) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"version": h.version,
	})
}

func (h *HTTPHandler) handleStatus(w http.ResponseWriter, r *http.Request) {
	summary, err := h.svc.Status(r.Context(), h.version)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

func (h *HTTPHandler) handleListEngines(w http.ResponseWriter, r *http.Request) {
	engines, err := h.svc.ListEngines(r.Context())
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"engines": engines})
}

func (h *HTTPHandler) handleListMediations(w http.ResponseWriter, r *http.Request) {
	meds, err := h.svc.ListMediations(r.Context())
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"mediations": meds})
}

func (h *HTTPHandler) handleDeployMediation(w http.ResponseWriter, r *http.Request) {
	archive, err := readArchiveBody(w, r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	actor := actorFromRequest(r, "cli")
	res, err := h.svc.DeployArchive(r.Context(), archive, actor)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (h *HTTPHandler) handleValidateMediation(w http.ResponseWriter, r *http.Request) {
	archive, err := readArchiveBody(w, r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	parsed, routes, err := h.svc.ValidateArchive(r.Context(), archive)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"valid":       true,
		"name":        parsed.Manifest.Metadata.Name,
		"version":     parsed.Manifest.Metadata.Version,
		"targetGroup": parsed.Manifest.Spec.TargetGroup,
		"routes":      routes,
	})
}

func (h *HTTPHandler) handleGetMediation(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	med, err := h.svc.GetMediation(r.Context(), name)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, med)
}

func (h *HTTPHandler) handleListVersions(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	versions, err := h.svc.ListMediationVersions(r.Context(), name)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"versions": versions})
}

func (h *HTTPHandler) handleRollbackMediation(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var req struct {
		Version string `json:"version"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.Version == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "version is required"})
		return
	}

	res, err := h.svc.Rollback(r.Context(), name, req.Version)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *HTTPHandler) handleStartMediation(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	med, err := h.svc.SetMediationStatus(r.Context(), name, store.StatusDeployed)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, med)
}

func (h *HTTPHandler) handleStopMediation(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	med, err := h.svc.SetMediationStatus(r.Context(), name, store.StatusStopped)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, med)
}

func (h *HTTPHandler) handleDeleteMediation(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := h.svc.DeleteMediation(r.Context(), name); err != nil {
		h.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handleListConfig(w http.ResponseWriter, r *http.Request) {
	scope := r.URL.Query().Get("scope")
	entries, err := h.svc.ListConfig(r.Context(), scope)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

func (h *HTTPHandler) handleSetConfig(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Scope       string `json:"scope"`
		Key         string `json:"key"`
		Value       string `json:"value"`
		IsSecret    bool   `json:"isSecret"`
		Description string `json:"description"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	actor := actorFromRequest(r, "cli")
	view, err := h.svc.SetConfig(r.Context(), req.Scope, req.Key, req.Value, req.IsSecret, req.Description, actor)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (h *HTTPHandler) handleDeleteConfig(w http.ResponseWriter, r *http.Request) {
	scope := r.PathValue("scope")
	key := r.PathValue("key")
	if err := h.svc.DeleteConfig(r.Context(), scope, key); err != nil {
		h.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handleListSDKKeys(w http.ResponseWriter, r *http.Request) {
	keys, err := h.svc.ListSDKKeys(r.Context())
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"keys": keys})
}

func (h *HTTPHandler) handleCreateSDKKey(w http.ResponseWriter, r *http.Request) {
	var req CreateSDKKeyParams
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	res, err := h.svc.CreateSDKKey(r.Context(), req)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (h *HTTPHandler) handleRevokeSDKKey(w http.ResponseWriter, r *http.Request) {
	hash := r.PathValue("hash")
	if err := h.svc.RevokeSDKKey(r.Context(), hash); err != nil {
		h.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handleQueryAudit(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := store.AuditFilter{
		CorrelationID:    q.Get("correlation_id"),
		ParentExchangeID: q.Get("parent_exchange_id"),
		MediationName:    q.Get("mediation"),
		RouteID:          q.Get("route"),
		EngineID:         q.Get("engine_id"),
		SourceApp:        q.Get("source_app"),
		MessageType:      q.Get("message_type"),
		Status:           q.Get("status"),
		HeaderKey:        q.Get("header_key"),
		HeaderValue:      q.Get("header_value"),
		Search:           q.Get("search"),
	}

	if rawFrom := strings.TrimSpace(q.Get("from")); rawFrom != "" {
		t, err := time.Parse(time.RFC3339Nano, rawFrom)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid 'from' timestamp (expected RFC3339)"})
			return
		}
		filter.From = t
	}
	if rawTo := strings.TrimSpace(q.Get("to")); rawTo != "" {
		t, err := time.Parse(time.RFC3339Nano, rawTo)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid 'to' timestamp (expected RFC3339)"})
			return
		}
		filter.To = t
	}
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid 'limit' parameter"})
			return
		}
		filter.Limit = n
	}
	if rawOffset := strings.TrimSpace(q.Get("offset")); rawOffset != "" {
		n, err := strconv.Atoi(rawOffset)
		if err != nil || n < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid 'offset' parameter"})
			return
		}
		filter.Offset = n
	}

	page, err := h.svc.QueryAudit(r.Context(), filter)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (h *HTTPHandler) handleGetAudit(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ex, err := h.svc.GetAudit(r.Context(), id)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ex)
}

func (h *HTTPHandler) handleGetAuditPayload(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	side := r.URL.Query().Get("side")
	if strings.TrimSpace(side) == "" {
		side = "in"
	}

	data, err := h.svc.GetAuditPayload(r.Context(), id, side)
	if err != nil {
		h.writeError(w, err)
		return
	}

	contentType := "application/octet-stream"
	if json.Valid(data) {
		contentType = "application/json"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("X-Siroq-Payload-Size", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (h *HTTPHandler) handleReplayAudit(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var input AuditReplayInput
	if err := decodeOptionalJSONBody(w, r, &input); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	overrideBody, hasOverrideBody, err := resolveOverrideBody(input.OverrideBody, input.OverrideBodyBase64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	res, err := h.svc.ReplayAudit(r.Context(), replay.AuditReplayRequest{
		ExchangeID:      id,
		ReplayedBy:      input.ReplayedBy,
		Reason:          input.Reason,
		OverrideHeaders: input.OverrideHeaders,
		OverrideBody:    overrideBody,
		HasOverrideBody: hasOverrideBody,
		TargetEngineID:  input.TargetEngineID,
	})
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *HTTPHandler) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	subject := q.Get("subject")
	var limit int
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid 'limit' parameter"})
			return
		}
		limit = n
	}

	msgs, err := h.svc.ListDLQ(r.Context(), subject, limit)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": msgs})
}

func (h *HTTPHandler) handleGetDLQ(w http.ResponseWriter, r *http.Request) {
	seq, err := parseDLQSeq(r.PathValue("seq"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	msg, err := h.svc.GetDLQ(r.Context(), seq)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, msg)
}

func (h *HTTPHandler) handleReplayDLQ(w http.ResponseWriter, r *http.Request) {
	seq, err := parseDLQSeq(r.PathValue("seq"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	var input DLQReplayInput
	if err := decodeOptionalJSONBody(w, r, &input); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	overrideBody, hasOverrideBody, err := resolveOverrideBody(input.OverrideBody, input.OverrideBodyBase64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	res, err := h.svc.ReplayDLQ(r.Context(), replay.DLQReplayRequest{
		Sequence:        seq,
		ReplayedBy:      input.ReplayedBy,
		Reason:          input.Reason,
		OverrideHeaders: input.OverrideHeaders,
		OverrideBody:    overrideBody,
		HasOverrideBody: hasOverrideBody,
		DeleteOnSuccess: input.DeleteOnSuccess,
	})
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *HTTPHandler) handleReplayDLQBatch(w http.ResponseWriter, r *http.Request) {
	var req replay.DLQBatchReplayRequest
	if err := decodeOptionalJSONBody(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	res, err := h.svc.ReplayDLQBatch(r.Context(), req)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *HTTPHandler) handleDeleteDLQ(w http.ResponseWriter, r *http.Request) {
	seq, err := parseDLQSeq(r.PathValue("seq"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := h.svc.DeleteDLQ(r.Context(), seq); err != nil {
		h.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handlePurgeDLQ(w http.ResponseWriter, r *http.Request) {
	var input DLQPurgeInput
	if err := decodeOptionalJSONBody(w, r, &input); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := h.svc.PurgeDLQ(r.Context(), input.Subject); err != nil {
		h.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handleListStreams(w http.ResponseWriter, r *http.Request) {
	streams, err := h.svc.ListStreams(r.Context())
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"streams": streams})
}

func (h *HTTPHandler) handleListStreamMessages(w http.ResponseWriter, r *http.Request) {
	streamName := r.PathValue("stream")
	q := r.URL.Query()
	subject := q.Get("subject")
	var limit int
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid 'limit' parameter"})
			return
		}
		limit = n
	}
	msgs, err := h.svc.ListStreamMessages(r.Context(), streamName, subject, limit)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": msgs})
}

func (h *HTTPHandler) handleGetStreamMessage(w http.ResponseWriter, r *http.Request) {
	streamName := r.PathValue("stream")
	seq, err := parseDLQSeq(r.PathValue("seq"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	msg, err := h.svc.GetStreamMessage(r.Context(), streamName, seq)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, msg)
}

func (h *HTTPHandler) handleDeleteStreamMessage(w http.ResponseWriter, r *http.Request) {
	streamName := r.PathValue("stream")
	seq, err := parseDLQSeq(r.PathValue("seq"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := h.svc.DeleteStreamMessage(r.Context(), streamName, seq); err != nil {
		h.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handleCopyStreamMessage(w http.ResponseWriter, r *http.Request) {
	h.handleTransferStreamMessage(w, r, false)
}

func (h *HTTPHandler) handleMoveStreamMessage(w http.ResponseWriter, r *http.Request) {
	h.handleTransferStreamMessage(w, r, true)
}

func (h *HTTPHandler) handleTransferStreamMessage(w http.ResponseWriter, r *http.Request, move bool) {
	streamName := r.PathValue("stream")
	seq, err := parseDLQSeq(r.PathValue("seq"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var input StreamTransferInput
	if err := decodeJSONBody(w, r, &input); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	overrideBody, hasOverrideBody, err := resolveOverrideBody(input.OverrideBody, input.OverrideBodyBase64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	res, err := h.svc.TransferStreamMessage(r.Context(), broker.TransferMessageRequest{
		SourceStream:    streamName,
		Sequence:        seq,
		TargetSubject:   input.TargetSubject,
		Move:            move,
		Actor:           actorFromRequest(r, "cli"),
		Reason:          input.Reason,
		OverrideHeaders: input.OverrideHeaders,
		OverrideBody:    overrideBody,
		HasOverrideBody: hasOverrideBody,
	})
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *HTTPHandler) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	mgr := h.svc.Auth()
	if mgr == nil || !mgr.Enabled() {
		writeJSON(w, http.StatusOK, map[string]any{
			"enabled": false,
			"user":    map[string]string{"username": "local-admin", "role": string(auth.RoleAdmin)},
		})
		return
	}
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	token, csrf, user, err := mgr.AuthenticateLocal(r.Context(), req.Username, req.Password)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid username or password"})
		return
	}
	mgr.SetSessionCookies(w, token, csrf)
	writeJSON(w, http.StatusOK, map[string]any{
		"token": token,
		"csrf":  csrf,
		"user":  toUserView(*user),
	})
}

func (h *HTTPHandler) handleAuthLogout(w http.ResponseWriter, _ *http.Request) {
	auth.ClearSessionCookies(w)
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handleAuthMe(w http.ResponseWriter, r *http.Request) {
	claims := auth.ClaimsFromContext(r.Context())
	if claims == nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "not authenticated"})
		return
	}
	writeJSON(w, http.StatusOK, claims)
}

func (h *HTTPHandler) handleOIDCLogin(w http.ResponseWriter, r *http.Request) {
	mgr := h.svc.Auth()
	if mgr == nil || mgr.OIDC() == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "OIDC SSO is not configured"})
		return
	}
	authURL, _, err := mgr.OIDC().AuthCodeURL(r.Context())
	if err != nil {
		h.logger.Error("OIDC AuthCodeURL failed", "error", err)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "OIDC provider unavailable"})
		return
	}
	http.Redirect(w, r, authURL, http.StatusFound)
}

func (h *HTTPHandler) handleOIDCCallback(w http.ResponseWriter, r *http.Request) {
	mgr := h.svc.Auth()
	if mgr == nil || mgr.OIDC() == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "OIDC SSO is not configured"})
		return
	}
	state := r.URL.Query().Get("state")
	code := r.URL.Query().Get("code")
	if state == "" || code == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing OIDC state or code"})
		return
	}
	ident, err := mgr.OIDC().Exchange(r.Context(), state, code)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
		return
	}
	enabled := true
	userView, err := h.svc.CreateUser(r.Context(), CreateUserParams{
		Username:    ident.Username,
		Email:       ident.Email,
		Role:        string(ident.Role),
		OIDCSubject: ident.Subject,
		Enabled:     &enabled,
	})
	if err != nil {
		h.writeError(w, err)
		return
	}
	token, csrf, err := mgr.IssueToken(userView.ID, userView.Username, ident.Role)
	if err != nil {
		h.writeError(w, err)
		return
	}
	mgr.SetSessionCookies(w, token, csrf)
	http.Redirect(w, r, "/ui/", http.StatusFound)
}

func (h *HTTPHandler) handleListUsers(w http.ResponseWriter, r *http.Request) {
	users, err := h.svc.ListUsers(r.Context())
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": users})
}

func (h *HTTPHandler) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	var req CreateUserParams
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	user, err := h.svc.CreateUser(r.Context(), req)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, user)
}

func (h *HTTPHandler) handleDeleteUser(w http.ResponseWriter, r *http.Request) {
	username := r.PathValue("username")
	if err := h.svc.DeleteUser(r.Context(), username); err != nil {
		h.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handleListAlertRules(w http.ResponseWriter, r *http.Request) {
	rules, err := h.svc.ListAlertRules(r.Context())
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rules": rules})
}

func (h *HTTPHandler) handleUpsertAlertRule(w http.ResponseWriter, r *http.Request) {
	var req store.AlertRule
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	saved, err := h.svc.UpsertAlertRule(r.Context(), req)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, saved)
}

func (h *HTTPHandler) handleDeleteAlertRule(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := h.svc.DeleteAlertRule(r.Context(), id); err != nil {
		h.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *HTTPHandler) handleListAlertEvents(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid 'limit' parameter"})
			return
		}
		limit = n
	}
	events, err := h.svc.ListAlertEvents(r.Context(), limit)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func actorFromRequest(r *http.Request, fallback string) string {
	if claims := auth.ClaimsFromContext(r.Context()); claims != nil && claims.Username != "" {
		return claims.Username
	}
	return fallback
}

func (h *HTTPHandler) writeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound), errors.Is(err, broker.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
	case errors.Is(err, ErrValidation), errors.Is(err, bundle.ErrInvalidBundle):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	case errors.Is(err, store.ErrConflict):
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
	default:
		h.logger.Error("internal controlplane error", "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
	}
}

func parseDLQSeq(raw string) (uint64, error) {
	seq, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
	if err != nil || seq == 0 {
		return 0, fmt.Errorf("invalid dlq sequence %q", raw)
	}
	return seq, nil
}

func resolveOverrideBody(overrideBody *string, overrideBodyBase64 string) ([]byte, bool, error) {
	if overrideBodyBase64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(overrideBodyBase64)
		if err != nil {
			return nil, false, fmt.Errorf("invalid overrideBodyBase64: %w", err)
		}
		return decoded, true, nil
	}
	if overrideBody != nil {
		return []byte(*overrideBody), true, nil
	}
	return nil, false, nil
}

func decodeOptionalJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	limited := http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	defer limited.Close()
	dec := json.NewDecoder(limited)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing data after JSON body")
	}
	return nil
}

func readArchiveBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	limited := http.MaxBytesReader(w, r.Body, bundle.MaxArchiveSize)
	defer limited.Close()
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, errors.New("empty request body")
	}
	return data, nil
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	limited := http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	defer limited.Close()
	dec := json.NewDecoder(limited)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
