package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/tranchida/gocamel"
	camelNATS "github.com/tranchida/gocamel/components/nats"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/store"
)

// Canonical Siroq exchange headers propagated across routes, audit events, DLQ, and replay.
const (
	HeaderExchangeID       = "X-Siroq-Exchange-Id"
	HeaderCorrelationID    = "X-Siroq-Correlation-Id"
	HeaderParentExchangeID = "X-Siroq-Parent-Exchange-Id"
	HeaderReplayedBy       = "X-Siroq-Replayed-By"
	HeaderReplay           = "X-Siroq-Replay"
	HeaderSource           = "X-Siroq-Source"
	HeaderType             = "X-Siroq-Type"
	HeaderMediation        = "X-Siroq-Mediation"
	HeaderRouteID          = "X-Siroq-Route-Id"
)

// DefaultMaxPayloadBytes is the default Claim-Check threshold (128 KiB) above which
// masked payloads are externalized to the siroq_payloads Object Store.
const DefaultMaxPayloadBytes = 128 * 1024

const defaultAuditOpTimeout = 5 * time.Second

// InterceptorConfig configures a route-level AuditInterceptor.
type InterceptorConfig struct {
	MediationName    string
	MediationVersion string
	EngineID         string
	FromURI          string
	Policy           bundle.AuditConfig
	Masker           *Masker
	Broker           *broker.Broker
	Publisher        *Publisher
	Logger           *slog.Logger
}

// NewInterceptor builds a gocamel.RouteInterceptor that assigns canonical Siroq
// headers, snapshots unmasked inputs prior to route execution, routes unhandled
// non-JetStream failures to SIROQ_DLQ, masks PII, externalizes large payloads,
// and publishes audit events according to Policy.
func NewInterceptor(cfg InterceptorConfig) gocamel.RouteInterceptor {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	masker := cfg.Masker
	if masker == nil {
		masker, _ = NewMasker(cfg.Policy, nil)
	}

	maxPayload := cfg.Policy.MaxPayloadBytes
	if maxPayload <= 0 {
		maxPayload = DefaultMaxPayloadBytes
	}

	policyLevel := strings.ToUpper(strings.TrimSpace(cfg.Policy.Level))
	if policyLevel == "" {
		policyLevel = "ON_ERROR"
	}

	return func(route *gocamel.Route, next func(*gocamel.Exchange) error) func(*gocamel.Exchange) error {
		routeID := ""
		if route != nil {
			routeID = route.ID
		}

		return func(exchange *gocamel.Exchange) error {
			if exchange == nil {
				return next(exchange)
			}
			if exchange.In == nil {
				exchange.In = gocamel.NewMessage()
			}

			startedAt := time.Now().UTC()

			exchangeID := ensureHeader(exchange.In, HeaderExchangeID, newExchangeID)
			corrID := ensureHeader(exchange.In, HeaderCorrelationID, uuid.NewString)
			exchange.In.SetHeader(HeaderMediation, cfg.MediationName)
			exchange.In.SetHeader(HeaderRouteID, routeID)

			headersIn := snapshotHeaders(exchange.In)
			bodyIn := snapshotBody(exchange.In)

			parentExchangeID := headerValueCI(headersIn, HeaderParentExchangeID)
			replayedBy := headerValueCI(headersIn, HeaderReplayedBy)
			sourceApp := headerValueCI(headersIn, HeaderSource)
			messageType := headerValueCI(headersIn, HeaderType)
			isReplay := strings.EqualFold(headerValueCI(headersIn, HeaderReplay), "true")

			err := next(exchange)
			durationMs := time.Since(startedAt).Milliseconds()

			baseCtx := exchange.Context
			if baseCtx == nil {
				baseCtx = context.Background()
			}
			opCtx, opCancel := context.WithTimeout(context.WithoutCancel(baseCtx), defaultAuditOpTimeout)
			defer opCancel()

			var (
				status       string
				causeErr     error
				errorType    string
				errorMessage string
			)

			switch {
			case gocamel.IsDeadLettered(exchange):
				status = store.AuditStatusDLQ
				causeErr = extractCaughtError(exchange, err)
				if causeErr != nil {
					errorType = fmt.Sprintf("%T", causeErr)
					errorMessage = masker.ScrubString(causeErr.Error())
				}

			case errors.Is(err, gocamel.ErrStopRouting):
				status = store.AuditStatusOK

			case err != nil:
				causeErr = err
				errorType = fmt.Sprintf("%T", err)
				errorMessage = masker.ScrubString(err.Error())

				if _, hasJS := camelNATS.GetJetStreamAck(exchange); hasJS {
					// JetStream consumer handles retries and DLQ via UnitOfWork synchronization.
					status = store.AuditStatusError
				} else if isReplay {
					// Avoid infinite DLQ re-insertion loops when a replay fails.
					status = store.AuditStatusError
				} else if cfg.Broker != nil {
					dlqHeaders := buildDLQHeaders(headersIn, exchangeID, corrID, cfg.MediationName, routeID, errorMessage)
					dlqSubject := broker.DLQSubject(cfg.MediationName, routeID)
					if dlqErr := cfg.Broker.PublishDLQ(opCtx, dlqSubject, dlqHeaders, bodyIn); dlqErr != nil {
						logger.Warn("failed to publish failed exchange to SIROQ_DLQ",
							"exchangeId", exchangeID,
							"mediation", cfg.MediationName,
							"route", routeID,
							"subject", dlqSubject,
							"error", dlqErr,
						)
						status = store.AuditStatusError
					} else {
						status = store.AuditStatusDLQ
					}
				} else {
					status = store.AuditStatusError
				}

			default:
				status = store.AuditStatusOK
			}

			if policyLevel == "OFF" {
				return err
			}
			if policyLevel == "ON_ERROR" && status == store.AuditStatusOK && !isReplay {
				return err
			}
			if cfg.Publisher == nil {
				return err
			}

			resp := exchange.GetResponse()
			headersOut := snapshotHeaders(resp)
			bodyOut := snapshotBody(resp)

			evt := Event{
				ID:               exchangeID,
				CorrelationID:    corrID,
				ParentExchangeID: parentExchangeID,
				MediationName:    cfg.MediationName,
				MediationVersion: cfg.MediationVersion,
				RouteID:          routeID,
				EngineID:         cfg.EngineID,
				SourceApp:        sourceApp,
				MessageType:      messageType,
				Status:           status,
				StartedAt:        startedAt,
				DurationMs:       durationMs,
				FromURI:          masker.ScrubString(cfg.FromURI),
				ErrorType:        errorType,
				ErrorMessage:     errorMessage,
				HeadersIn:        masker.MaskHeaders(headersIn),
				HeadersOut:       masker.MaskHeaders(headersOut),
				BodyInSize:       int64(len(bodyIn)),
				BodyOutSize:      int64(len(bodyOut)),
				ReplayedBy:       replayedBy,
				CreatedAt:        startedAt,
			}

			includeBodiesAndSteps := policyLevel != "METADATA" || status != store.AuditStatusOK
			if includeBodiesAndSteps {
				maskedIn := masker.MaskPayload(bodyIn)
				maskedOut := masker.MaskPayload(bodyOut)

				if len(maskedIn) > 0 {
					if len(maskedIn) > maxPayload && cfg.Broker != nil {
						ref := exchangeID + ".in"
						if putErr := cfg.Broker.PutPayload(opCtx, ref, maskedIn); putErr != nil {
							logger.Warn("failed to externalize input payload; storing inline",
								"exchangeId", exchangeID,
								"ref", ref,
								"error", putErr,
							)
							evt.BodyInInline = maskedIn
						} else {
							evt.BodyInRef = ref
						}
					} else {
						evt.BodyInInline = maskedIn
					}
				}

				if len(maskedOut) > 0 {
					if len(maskedOut) > maxPayload && cfg.Broker != nil {
						ref := exchangeID + ".out"
						if putErr := cfg.Broker.PutPayload(opCtx, ref, maskedOut); putErr != nil {
							logger.Warn("failed to externalize output payload; storing inline",
								"exchangeId", exchangeID,
								"ref", ref,
								"error", putErr,
							)
							evt.BodyOutInline = maskedOut
						} else {
							evt.BodyOutRef = ref
						}
					} else {
						evt.BodyOutInline = maskedOut
					}
				}

				evt.Steps = mapMessageHistory(exchange, status, causeErr, masker)
			}

			if pubErr := cfg.Publisher.Publish(opCtx, evt); pubErr != nil {
				logger.Warn("failed to publish audit event",
					"exchangeId", exchangeID,
					"mediation", cfg.MediationName,
					"route", routeID,
					"error", pubErr,
				)
			}

			return err
		}
	}
}

func newExchangeID() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}

func ensureHeader(msg *gocamel.Message, key string, gen func() string) string {
	if v, ok := msg.GetHeaderAsString(key); ok && strings.TrimSpace(v) != "" {
		return v
	}
	for k, raw := range msg.GetHeaders() {
		if strings.EqualFold(k, key) && raw != nil {
			if s := strings.TrimSpace(gocamel.FormatValue(raw)); s != "" {
				msg.SetHeader(key, s)
				return s
			}
		}
	}
	val := gen()
	msg.SetHeader(key, val)
	return val
}

func snapshotHeaders(msg *gocamel.Message) map[string]string {
	if msg == nil {
		return map[string]string{}
	}
	raw := msg.GetHeaders()
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if v == nil {
			continue
		}
		out[k] = gocamel.FormatValue(v)
	}
	return out
}

func snapshotBody(msg *gocamel.Message) []byte {
	if msg == nil {
		return nil
	}
	body := msg.GetBody()
	if body == nil {
		return nil
	}
	switch v := body.(type) {
	case []byte:
		return bytes.Clone(v)
	case string:
		return []byte(v)
	case json.RawMessage:
		return bytes.Clone(v)
	case io.Reader:
		data, err := io.ReadAll(v)
		if err != nil {
			return nil
		}
		msg.SetBody(data)
		return bytes.Clone(data)
	case error:
		return []byte(v.Error())
	case fmt.Stringer:
		return []byte(v.String())
	default:
		if b, err := gocamel.PayloadBytes(body); err == nil {
			return bytes.Clone(b)
		}
		if b, err := json.Marshal(body); err == nil {
			return b
		}
		return []byte(gocamel.FormatValue(body))
	}
}

func headerValueCI(headers map[string]string, key string) string {
	if v, ok := headers[key]; ok {
		return v
	}
	for k, v := range headers {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return ""
}

func extractCaughtError(exchange *gocamel.Exchange, fallback error) error {
	if val, ok := exchange.GetProperty(gocamel.CamelExceptionCaught); ok && val != nil {
		if caught, ok := val.(error); ok && caught != nil {
			return caught
		}
		return errors.New(fmt.Sprint(val))
	}
	return fallback
}

func buildDLQHeaders(
	headersIn map[string]string,
	exchangeID, corrID, mediationName, routeID, scrubbedErrMsg string,
) nats.Header {
	hdr := make(nats.Header, len(headersIn)+5)
	for k, v := range headersIn {
		if !isValidNATSHeaderKey(k) {
			continue
		}
		hdr[k] = []string{sanitizeHeaderValue(v)}
	}
	hdr[HeaderExchangeID] = []string{sanitizeHeaderValue(exchangeID)}
	hdr[HeaderCorrelationID] = []string{sanitizeHeaderValue(corrID)}
	hdr[HeaderMediation] = []string{sanitizeHeaderValue(mediationName)}
	hdr[HeaderRouteID] = []string{sanitizeHeaderValue(routeID)}
	if msg := sanitizeHeaderValue(scrubbedErrMsg); msg != "" {
		hdr["X-DLQ-Error"] = []string{msg}
	}
	return hdr
}

func isValidNATSHeaderKey(key string) bool {
	if key == "" {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		if c <= 0x20 || c == 0x7f || c == ':' {
			return false
		}
	}
	return true
}

func sanitizeHeaderValue(s string) string {
	s = strings.ReplaceAll(s, "\x00", "")
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return strings.TrimSpace(s)
}

func mapMessageHistory(
	exchange *gocamel.Exchange,
	status string,
	causeErr error,
	masker *Masker,
) []store.AuditStep {
	history := gocamel.GetMessageHistory(exchange)
	if len(history) == 0 {
		return nil
	}
	steps := make([]store.AuditStep, len(history))
	markLastFailed := (status == store.AuditStatusError || status == store.AuditStatusDLQ) && causeErr != nil

	for i, entry := range history {
		step := store.AuditStep{
			StepIndex:   i,
			ProcessorID: entry.NodeID,
			Status:      store.AuditStatusOK,
			DurationMs:  entry.Elapsed.Milliseconds(),
		}
		if markLastFailed && i == len(history)-1 {
			step.Status = store.AuditStatusError
			step.ErrorMessage = masker.ScrubString(causeErr.Error())
		}
		steps[i] = step
	}
	return steps
}
