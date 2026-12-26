package replay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/tranchida/gocamel"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/store"
)

// Service orchestrates transaction replay from persisted audit history and
// SIROQ_DLQ, as well as DLQ inspection and cleanup.
type Service struct {
	store  store.Store
	broker *broker.Broker
	logger *slog.Logger
}

// NewService creates a new Replay Service.
func NewService(st store.Store, brk *broker.Broker, logger *slog.Logger) (*Service, error) {
	if st == nil {
		return nil, errors.New("replay service requires a non-nil store")
	}
	if brk == nil {
		return nil, errors.New("replay service requires a non-nil broker")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		store:  st,
		broker: brk,
		logger: logger.With("component", "replay"),
	}, nil
}

// AuditReplayRequest describes a replay triggered from an audited exchange record.
type AuditReplayRequest struct {
	ExchangeID      string            `json:"exchangeId"`
	ReplayedBy      string            `json:"replayedBy,omitempty"`
	Reason          string            `json:"reason,omitempty"`
	OverrideHeaders map[string]string `json:"overrideHeaders,omitempty"`
	OverrideBody    []byte            `json:"overrideBody,omitempty"`
	HasOverrideBody bool              `json:"hasOverrideBody,omitempty"`
	TargetEngineID  string            `json:"targetEngineId,omitempty"`
}

// DLQReplayRequest describes a replay triggered from a message in SIROQ_DLQ.
type DLQReplayRequest struct {
	Sequence        uint64            `json:"sequence"`
	ReplayedBy      string            `json:"replayedBy,omitempty"`
	Reason          string            `json:"reason,omitempty"`
	OverrideHeaders map[string]string `json:"overrideHeaders,omitempty"`
	OverrideBody    []byte            `json:"overrideBody,omitempty"`
	HasOverrideBody bool              `json:"hasOverrideBody,omitempty"`
	DeleteOnSuccess *bool             `json:"deleteOnSuccess,omitempty"` // default true
}

// DLQBatchReplayRequest filters and replays a batch of messages from SIROQ_DLQ.
type DLQBatchReplayRequest struct {
	Subject         string `json:"subject,omitempty"`
	MediationName   string `json:"mediationName,omitempty"`
	RouteID         string `json:"routeId,omitempty"`
	Limit           int    `json:"limit,omitempty"`
	ReplayedBy      string `json:"replayedBy,omitempty"`
	Reason          string `json:"reason,omitempty"`
	DeleteOnSuccess *bool  `json:"deleteOnSuccess,omitempty"` // default true
}

// DLQBatchReplayResult summarizes the outcome of ReplayDLQBatch.
type DLQBatchReplayResult struct {
	Attempted int                   `json:"attempted"`
	Succeeded int                   `json:"succeeded"`
	Failed    int                   `json:"failed"`
	Results   []broker.ReplayResult `json:"results"`
}

// ReplayAuditExchange replays an audited exchange (optionally overriding headers,
// body, or target engine) and marks the original exchange REPLAYED on OK.
func (s *Service) ReplayAuditExchange(ctx context.Context, req AuditReplayRequest) (*broker.ReplayResult, error) {
	if strings.TrimSpace(req.ExchangeID) == "" {
		return nil, errors.New("exchangeId is required")
	}

	ex, err := s.store.GetAuditExchange(ctx, req.ExchangeID)
	if err != nil {
		return nil, err
	}

	cmd := broker.ReplayCommand{
		MediationName:    ex.MediationName,
		RouteID:          ex.RouteID,
		CorrelationID:    ex.CorrelationID,
		ParentExchangeID: ex.ID,
		ReplayedBy:       req.ReplayedBy,
		Reason:           req.Reason,
		Headers:          sanitizeReplayHeaders(ex.HeadersIn, req.OverrideHeaders),
	}
	if req.HasOverrideBody || len(req.OverrideBody) > 0 {
		cmd.Body = req.OverrideBody
		cmd.BodyRef = ""
	} else {
		cmd.Body = ex.BodyInInline
		cmd.BodyRef = ex.BodyInRef
	}

	var res *broker.ReplayResult
	if req.TargetEngineID != "" {
		res, err = s.broker.RequestEngineReplay(ctx, req.TargetEngineID, cmd)
	} else {
		med, medErr := s.store.GetMediation(ctx, ex.MediationName)
		if medErr != nil {
			return nil, medErr
		}
		res, err = s.broker.RequestReplay(ctx, med.TargetGroup, cmd)
	}
	if err != nil {
		return nil, err
	}

	if res.Status == store.AuditStatusOK {
		if markErr := s.store.MarkAuditExchangeReplayed(ctx, ex.ID, req.ReplayedBy); markErr != nil {
			return res, fmt.Errorf("marking audit exchange %s replayed: %w", ex.ID, markErr)
		}
	}

	return res, nil
}

// ReplayDLQMessage replays a dead-lettered message from SIROQ_DLQ (optionally
// overriding headers or body) and deletes the DLQ entry + marks audit REPLAYED on OK.
func (s *Service) ReplayDLQMessage(ctx context.Context, req DLQReplayRequest) (*broker.ReplayResult, error) {
	if req.Sequence == 0 {
		return nil, errors.New("sequence must be greater than zero")
	}

	msg, err := s.broker.GetDLQMessage(ctx, req.Sequence)
	if err != nil {
		return nil, err
	}

	med, err := s.store.GetMediation(ctx, msg.MediationName)
	if err != nil {
		return nil, err
	}

	cmd := broker.ReplayCommand{
		MediationName:    msg.MediationName,
		RouteID:          msg.RouteID,
		CorrelationID:    msg.CorrelationID,
		ParentExchangeID: msg.ExchangeID,
		ReplayedBy:       req.ReplayedBy,
		Reason:           req.Reason,
		Headers:          sanitizeReplayHeaders(msg.Headers, req.OverrideHeaders),
	}
	if req.HasOverrideBody || len(req.OverrideBody) > 0 {
		cmd.Body = req.OverrideBody
		cmd.BodyRef = ""
	} else {
		cmd.Body = msg.Body
	}

	res, err := s.broker.RequestReplay(ctx, med.TargetGroup, cmd)
	if err != nil {
		return nil, err
	}

	if res.Status == store.AuditStatusOK {
		if msg.ExchangeID != "" {
			if markErr := s.store.MarkAuditExchangeReplayed(ctx, msg.ExchangeID, req.ReplayedBy); markErr != nil && !errors.Is(markErr, store.ErrNotFound) {
				return res, fmt.Errorf("marking audit exchange %s replayed: %w", msg.ExchangeID, markErr)
			}
		}

		deleteOnSuccess := req.DeleteOnSuccess == nil || *req.DeleteOnSuccess
		if deleteOnSuccess {
			if delErr := s.broker.DeleteDLQMessage(ctx, req.Sequence); delErr != nil && !errors.Is(delErr, broker.ErrNotFound) {
				return res, fmt.Errorf("deleting DLQ message %d: %w", req.Sequence, delErr)
			}
		}
	}

	return res, nil
}

// ReplayDLQBatch replays matching messages from SIROQ_DLQ up to req.Limit.
func (s *Service) ReplayDLQBatch(ctx context.Context, req DLQBatchReplayRequest) (*DLQBatchReplayResult, error) {
	subject := req.Subject
	if subject == "" {
		if req.MediationName != "" && req.RouteID != "" {
			subject = broker.DLQSubject(req.MediationName, req.RouteID)
		} else if req.MediationName != "" {
			subject = strings.TrimSuffix(broker.DLQSubject(req.MediationName, "x"), ".x") + ".*"
		}
	}

	msgs, err := s.broker.ListDLQMessages(ctx, subject, req.Limit)
	if err != nil {
		return nil, err
	}

	out := &DLQBatchReplayResult{
		Results: make([]broker.ReplayResult, 0, len(msgs)),
	}
	for _, msg := range msgs {
		if req.MediationName != "" && msg.MediationName != req.MediationName {
			continue
		}
		if req.RouteID != "" && msg.RouteID != req.RouteID {
			continue
		}

		out.Attempted++
		res, replayErr := s.ReplayDLQMessage(ctx, DLQReplayRequest{
			Sequence:        msg.Sequence,
			ReplayedBy:      req.ReplayedBy,
			Reason:          req.Reason,
			DeleteOnSuccess: req.DeleteOnSuccess,
		})
		if replayErr != nil {
			out.Failed++
			out.Results = append(out.Results, broker.ReplayResult{
				CorrelationID: msg.CorrelationID,
				MediationName: msg.MediationName,
				RouteID:       msg.RouteID,
				Status:        store.AuditStatusError,
				Error:         replayErr.Error(),
			})
			continue
		}

		out.Results = append(out.Results, *res)
		if res.Status == store.AuditStatusOK {
			out.Succeeded++
		} else {
			out.Failed++
		}
	}

	return out, nil
}

// ListDLQ returns messages from SIROQ_DLQ ordered newest-first.
func (s *Service) ListDLQ(ctx context.Context, subject string, limit int) ([]broker.DLQMessage, error) {
	return s.broker.ListDLQMessages(ctx, subject, limit)
}

// GetDLQ returns a single DLQ message by stream sequence.
func (s *Service) GetDLQ(ctx context.Context, seq uint64) (*broker.DLQMessage, error) {
	return s.broker.GetDLQMessage(ctx, seq)
}

// DeleteDLQ deletes a single DLQ message by stream sequence.
func (s *Service) DeleteDLQ(ctx context.Context, seq uint64) error {
	return s.broker.DeleteDLQMessage(ctx, seq)
}

// PurgeDLQ removes all (or subject-matching) messages from SIROQ_DLQ.
func (s *Service) PurgeDLQ(ctx context.Context, subject string) error {
	return s.broker.PurgeDLQ(ctx, subject)
}

func sanitizeReplayHeaders(base map[string]string, overrides map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(overrides))
	for k, v := range base {
		if shouldStripReplayHeader(k) {
			continue
		}
		out[k] = v
	}
	for k, v := range overrides {
		if shouldStripReplayHeader(k) {
			continue
		}
		out[k] = v
	}
	return out
}

func shouldStripReplayHeader(key string) bool {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(key)), "x-dlq-") {
		return true
	}
	return gocamel.IsCamelHeader(key)
}
