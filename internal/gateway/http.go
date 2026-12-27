package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	siroqv1 "github.com/tranchida/siroq/gen/siroq/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// HTTPHandler exposes the Gateway HTTP/JSON fallback endpoints:
//   - POST /gateway/v1/publish
//   - POST /gateway/v1/request
type HTTPHandler struct {
	srv *Server
	mux *http.ServeMux
}

// NewHTTPHandler creates an HTTP fallback handler backed by srv.
func NewHTTPHandler(srv *Server) *HTTPHandler {
	h := &HTTPHandler{
		srv: srv,
		mux: http.NewServeMux(),
	}
	h.mux.HandleFunc("POST /gateway/v1/publish", h.handlePublish)
	h.mux.HandleFunc("POST /gateway/v1/request", h.handleRequest)
	return h
}

func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	h.mux.ServeHTTP(w, r)
}

func (h *HTTPHandler) handlePublish(w http.ResponseWriter, r *http.Request) {
	principal, err := h.srv.auth.AuthenticateHTTP(r)
	if err != nil {
		writeHTTPError(w, http.StatusUnauthorized, err.Error())
		return
	}

	env, err := envelopeFromHTTPRequest(w, r, h.srv.cfg.MaxPayloadBytes)
	if err != nil {
		writeHTTPError(w, http.StatusBadRequest, err.Error())
		return
	}

	ack, err := h.srv.publishEnvelope(r.Context(), principal, env)
	if err != nil {
		writeGRPCStatusAsHTTP(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"messageId": ack.MessageId,
		"stream":    ack.Stream,
		"sequence":  ack.Sequence,
		"duplicate": ack.Duplicate,
	})
}

func (h *HTTPHandler) handleRequest(w http.ResponseWriter, r *http.Request) {
	principal, err := h.srv.auth.AuthenticateHTTP(r)
	if err != nil {
		writeHTTPError(w, http.StatusUnauthorized, err.Error())
		return
	}

	env, err := envelopeFromHTTPRequest(w, r, h.srv.cfg.MaxPayloadBytes)
	if err != nil {
		writeHTTPError(w, http.StatusBadRequest, err.Error())
		return
	}

	reply, err := h.srv.requestEnvelope(r.Context(), principal, env)
	if err != nil {
		writeGRPCStatusAsHTTP(w, err)
		return
	}

	w.Header().Set("Content-Type", reply.ContentType)
	w.Header().Set(HeaderMessageID, reply.MessageId)
	w.Header().Set(HeaderCorrelationID, reply.CorrelationId)
	w.Header().Set(HeaderSource, reply.Source)
	w.Header().Set(HeaderType, reply.Type)
	if reply.Traceparent != "" {
		w.Header().Set(HeaderTraceparent, reply.Traceparent)
	}
	for k, v := range reply.Headers {
		w.Header().Set(HeaderMetaPrefix+k, v)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(reply.Body)
}

func envelopeFromHTTPRequest(w http.ResponseWriter, r *http.Request, maxBytes int) (*siroqv1.Envelope, error) {
	limited := http.MaxBytesReader(w, r.Body, int64(maxBytes)+1)
	defer limited.Close()
	body, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}

	msgID := strings.TrimSpace(r.Header.Get(HeaderMessageID))
	if msgID == "" {
		if id, err := uuid.NewV7(); err == nil {
			msgID = id.String()
		} else {
			msgID = uuid.NewString()
		}
	}

	ts := timestamppb.Now()
	if tsRaw := strings.TrimSpace(r.Header.Get(HeaderTimestamp)); tsRaw != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, tsRaw); err == nil {
			ts = timestamppb.New(parsed.UTC())
		}
	}

	contentType := strings.TrimSpace(r.Header.Get(HeaderContentType))
	if contentType == "" {
		contentType = strings.TrimSpace(r.Header.Get("Content-Type"))
	}
	if contentType == "" {
		contentType = "application/json"
	}

	var ttlMs int64
	if rawTTL := strings.TrimSpace(r.Header.Get(HeaderTTL)); rawTTL != "" {
		if n, err := strconv.ParseInt(rawTTL, 10, 64); err == nil {
			ttlMs = n
		}
	}
	var priority int32
	if rawPrio := strings.TrimSpace(r.Header.Get(HeaderPriority)); rawPrio != "" {
		if n, err := strconv.Atoi(rawPrio); err == nil {
			priority = int32(n)
		}
	}

	meta := make(map[string]string)
	for k, vals := range r.Header {
		if len(vals) == 0 {
			continue
		}
		if strings.HasPrefix(strings.ToLower(k), strings.ToLower(HeaderMetaPrefix)) {
			metaKey := k[len(HeaderMetaPrefix):]
			if metaKey != "" {
				meta[metaKey] = vals[0]
			}
		}
	}

	return &siroqv1.Envelope{
		MessageId:      msgID,
		CorrelationId:  strings.TrimSpace(r.Header.Get(HeaderCorrelationID)),
		Source:         strings.TrimSpace(r.Header.Get(HeaderSource)),
		Type:           strings.TrimSpace(r.Header.Get(HeaderType)),
		Destination:    strings.TrimSpace(r.Header.Get(HeaderDestination)),
		ContentType:    contentType,
		Timestamp:      ts,
		IdempotencyKey: strings.TrimSpace(r.Header.Get(HeaderIdempotencyKey)),
		Traceparent:    strings.TrimSpace(r.Header.Get(HeaderTraceparent)),
		Tracestate:     strings.TrimSpace(r.Header.Get(HeaderTracestate)),
		TtlMs:          ttlMs,
		Tenant:         strings.TrimSpace(r.Header.Get(HeaderTenant)),
		Priority:       priority,
		PayloadRef:     strings.TrimSpace(r.Header.Get(HeaderPayloadRef)),
		Headers:        meta,
		Body:           body,
	}, nil
}

func writeGRPCStatusAsHTTP(w http.ResponseWriter, err error) {
	st, ok := status.FromError(err)
	if !ok {
		writeHTTPError(w, http.StatusInternalServerError, err.Error())
		return
	}
	code := http.StatusInternalServerError
	switch st.Code() {
	case codes.InvalidArgument:
		code = http.StatusBadRequest
	case codes.Unauthenticated:
		code = http.StatusUnauthorized
	case codes.PermissionDenied:
		code = http.StatusForbidden
	case codes.NotFound:
		code = http.StatusNotFound
	case codes.DeadlineExceeded:
		code = http.StatusGatewayTimeout
	case codes.Unavailable:
		code = http.StatusServiceUnavailable
	}
	writeHTTPError(w, code, st.Message())
}

func writeHTTPError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
