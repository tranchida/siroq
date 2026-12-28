package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	yamldsl "github.com/tranchida/gocamel/dsl/yaml"
	"github.com/tranchida/siroq/internal/alerting"
	"github.com/tranchida/siroq/internal/auth"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/engine"
	"github.com/tranchida/siroq/internal/gateway"
	"github.com/tranchida/siroq/internal/replay"
	"github.com/tranchida/siroq/internal/store"
)

// ErrValidation signals that a submitted mediation bundle failed validation.
var ErrValidation = errors.New("validation failed")

// Service orchestrates mediation lifecycle, config/secrets, audit/DLQ inspection, replay, and engine fleet visibility.
type Service struct {
	store  store.Store
	broker *broker.Broker
	seal   *crypto.Seal
	policy engine.ComponentPolicy
	replay *replay.Service
	auth   *auth.Manager
	logger *slog.Logger
}

// Config holds dependencies for constructing a Control Plane Service.
type Config struct {
	Store  store.Store
	Broker *broker.Broker
	Seal   *crypto.Seal
	Policy engine.ComponentPolicy
	Replay *replay.Service
	Auth   *auth.Manager
	Logger *slog.Logger
}

// NewService creates a Control Plane Service.
func NewService(cfg Config) (*Service, error) {
	if cfg.Store == nil {
		return nil, errors.New("controlplane requires a non-nil store")
	}
	if cfg.Broker == nil {
		return nil, errors.New("controlplane requires a non-nil broker")
	}
	if cfg.Seal == nil {
		return nil, errors.New("controlplane requires a non-nil crypto seal")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	replaySvc := cfg.Replay
	if replaySvc == nil {
		var err error
		replaySvc, err = replay.NewService(cfg.Store, cfg.Broker, logger)
		if err != nil {
			return nil, fmt.Errorf("initializing replay service: %w", err)
		}
	}
	return &Service{
		store:  cfg.Store,
		broker: cfg.Broker,
		seal:   cfg.Seal,
		policy: cfg.Policy,
		replay: replaySvc,
		auth:   cfg.Auth,
		logger: logger.With("component", "controlplane"),
	}, nil
}

// Auth returns the configured auth Manager (nil when authentication is not wired).
func (s *Service) Auth() *auth.Manager { return s.auth }

// DeployResult is returned after deploying a mediation archive.
type DeployResult struct {
	Mediation store.Mediation        `json:"mediation"`
	Version   store.MediationVersion `json:"version"`
	Routes    []string               `json:"routes"`
}

// ConfigView is the API-safe representation of a ConfigEntry (secrets are always masked).
type ConfigView struct {
	Scope       string    `json:"scope"`
	Key         string    `json:"key"`
	Value       string    `json:"value"`
	IsSecret    bool      `json:"isSecret"`
	Description string    `json:"description"`
	UpdatedBy   string    `json:"updatedBy"`
	UpdatedAt   time.Time `json:"updatedAt"`
}

// StatusSummary aggregates cluster health, engines, and deployed mediations.
type StatusSummary struct {
	Status     string                `json:"status"`
	Version    string                `json:"version"`
	Mediations []store.Mediation     `json:"mediations"`
	Engines    []broker.EngineStatus `json:"engines"`
}

// AuditStats holds aggregate counts of persisted audit exchanges by status.
type AuditStats struct {
	Total    int64 `json:"total"`
	OK       int64 `json:"ok"`
	Error    int64 `json:"error"`
	DLQ      int64 `json:"dlq"`
	Replayed int64 `json:"replayed"`
}

// RouteFileGraph pairs a bundle route file with its parsed, secret-free AST graph.
type RouteFileGraph struct {
	File  string         `json:"file"`
	YAML  string         `json:"yaml"`
	Graph *yamldsl.Graph `json:"graph"`
}

// ScriptFileSource holds a JavaScript processor source file embedded in a bundle.
type ScriptFileSource struct {
	File   string `json:"file"`
	Source string `json:"source"`
}

// MediationBundleDetail holds the parsed bundle contents and route graphs for a mediation version.
type MediationBundleDetail struct {
	Mediation   store.Mediation      `json:"mediation"`
	Version     store.MediationVersion `json:"version"`
	Bundle      *bundle.Bundle       `json:"-"`
	RouteFiles  []RouteFileGraph     `json:"routeFiles"`
	ScriptFiles []ScriptFileSource   `json:"scriptFiles,omitempty"`
	AllRoutes   []*yamldsl.RouteSpec `json:"allRoutes"`
}

// SyncAllToBroker re-publishes persisted configuration and active mediations into NATS KV.
func (s *Service) SyncAllToBroker(ctx context.Context) error {
	configs, err := s.store.ListConfigEntries(ctx, "")
	if err != nil {
		return fmt.Errorf("loading persisted configs for sync: %w", err)
	}
	for _, c := range configs {
		if err := s.broker.PutConfigRecord(ctx, broker.ConfigRecord{
			Scope:     c.Scope,
			Key:       c.Key,
			ValueEnc:  c.ValueEnc,
			IsSecret:  c.IsSecret,
			UpdatedAt: c.UpdatedAt,
		}); err != nil {
			return fmt.Errorf("syncing config %s/%s: %w", c.Scope, c.Key, err)
		}
	}

	mediations, err := s.store.ListMediations(ctx)
	if err != nil {
		return fmt.Errorf("loading persisted mediations for sync: %w", err)
	}
	for _, m := range mediations {
		if m.ActiveVersion == "" {
			continue
		}
		ver, err := s.store.GetMediationVersion(ctx, m.Name, m.ActiveVersion)
		if err != nil {
			s.logger.Warn("skipping mediation sync; active version missing", "mediation", m.Name, "version", m.ActiveVersion)
			continue
		}
		if err := s.broker.PutBundleDeployment(ctx, broker.BundleDeployment{
			MediationName: m.Name,
			TargetGroup:   m.TargetGroup,
			Version:       ver.Version,
			DesiredState:  m.Status,
			Checksum:      ver.ChecksumSHA256,
			Archive:       ver.BundleZip,
			UpdatedAt:     m.UpdatedAt,
		}); err != nil {
			return fmt.Errorf("syncing mediation %s: %w", m.Name, err)
		}
	}
	return nil
}

// ValidateArchive parses and dry-run validates a bundle archive without saving or deploying it.
func (s *Service) ValidateArchive(ctx context.Context, archive []byte) (*bundle.Bundle, []string, error) {
	parsed, err := bundle.ParseArchive(archive)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrValidation, err)
	}

	lookup, err := s.buildStoreLookup(ctx)
	if err != nil {
		return nil, nil, err
	}

	routes, err := engine.ValidateBundle(parsed, lookup, s.seal, s.policy)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrValidation, err)
	}
	return parsed, routes, nil
}

// DeployArchive validates, stores, and broadcasts a new mediation bundle version to engines.
func (s *Service) DeployArchive(ctx context.Context, archive []byte, actor string) (*DeployResult, error) {
	parsed, routes, err := s.ValidateArchive(ctx, archive)
	if err != nil {
		return nil, err
	}

	med, ver, err := s.store.DeployMediationVersion(ctx, store.DeployMediationParams{
		Name:           parsed.Manifest.Metadata.Name,
		Description:    parsed.Manifest.Metadata.Description,
		TargetGroup:    parsed.Manifest.Spec.TargetGroup,
		Version:        parsed.Manifest.Metadata.Version,
		ManifestYAML:   string(parsed.ManifestYAML),
		BundleZip:      parsed.Archive,
		ChecksumSHA256: parsed.Checksum,
		CreatedBy:      actor,
	})
	if err != nil {
		return nil, fmt.Errorf("persisting mediation %s: %w", parsed.Manifest.Metadata.Name, err)
	}

	if err := s.broker.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: med.Name,
		TargetGroup:   med.TargetGroup,
		Version:       ver.Version,
		DesiredState:  store.StatusDeployed,
		Checksum:      ver.ChecksumSHA256,
		Archive:       ver.BundleZip,
		UpdatedAt:     med.UpdatedAt,
	}); err != nil {
		return nil, fmt.Errorf("publishing deployment to NATS KV: %w", err)
	}

	s.logger.Info("mediation deployed", "mediation", med.Name, "version", ver.Version, "group", med.TargetGroup, "routes", routes)
	return &DeployResult{
		Mediation: *med,
		Version:   *ver,
		Routes:    routes,
	}, nil
}

// Rollback switches a mediation back to a previously stored version and triggers hot-reload.
func (s *Service) Rollback(ctx context.Context, mediationName, targetVersion string) (*DeployResult, error) {
	ver, err := s.store.GetMediationVersion(ctx, mediationName, targetVersion)
	if err != nil {
		return nil, err
	}

	_, routes, err := s.ValidateArchive(ctx, ver.BundleZip)
	if err != nil {
		return nil, err
	}

	med, activeVer, err := s.store.SetMediationActiveVersion(ctx, mediationName, targetVersion, store.StatusDeployed)
	if err != nil {
		return nil, err
	}

	if err := s.broker.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: med.Name,
		TargetGroup:   med.TargetGroup,
		Version:       activeVer.Version,
		DesiredState:  store.StatusDeployed,
		Checksum:      activeVer.ChecksumSHA256,
		Archive:       activeVer.BundleZip,
		UpdatedAt:     med.UpdatedAt,
	}); err != nil {
		return nil, fmt.Errorf("publishing rollback to NATS KV: %w", err)
	}

	s.logger.Info("mediation rolled back", "mediation", med.Name, "version", activeVer.Version)
	return &DeployResult{
		Mediation: *med,
		Version:   *activeVer,
		Routes:    routes,
	}, nil
}

// SetMediationStatus starts or stops a deployed mediation across all matching engines.
func (s *Service) SetMediationStatus(ctx context.Context, mediationName, status string) (*store.Mediation, error) {
	med, err := s.store.SetMediationStatus(ctx, mediationName, status)
	if err != nil {
		return nil, err
	}
	ver, err := s.store.GetMediationVersion(ctx, med.Name, med.ActiveVersion)
	if err != nil {
		return nil, err
	}

	if err := s.broker.PutBundleDeployment(ctx, broker.BundleDeployment{
		MediationName: med.Name,
		TargetGroup:   med.TargetGroup,
		Version:       ver.Version,
		DesiredState:  status,
		Checksum:      ver.ChecksumSHA256,
		Archive:       ver.BundleZip,
		UpdatedAt:     med.UpdatedAt,
	}); err != nil {
		return nil, fmt.Errorf("publishing status change to NATS KV: %w", err)
	}

	s.logger.Info("mediation status updated", "mediation", med.Name, "status", status)
	return med, nil
}

// DeleteMediation removes a mediation from storage and instructs engines to unload it.
func (s *Service) DeleteMediation(ctx context.Context, mediationName string) error {
	med, err := s.store.GetMediation(ctx, mediationName)
	if err != nil {
		return err
	}
	if err := s.broker.DeleteBundleDeployment(ctx, med.TargetGroup, med.Name); err != nil {
		return err
	}
	if err := s.store.DeleteMediation(ctx, mediationName); err != nil {
		return err
	}
	s.logger.Info("mediation deleted", "mediation", mediationName)
	return nil
}

// ListMediations lists all registered mediations.
func (s *Service) ListMediations(ctx context.Context) ([]store.Mediation, error) {
	return s.store.ListMediations(ctx)
}

// GetMediation returns metadata for a single mediation.
func (s *Service) GetMediation(ctx context.Context, name string) (*store.Mediation, error) {
	return s.store.GetMediation(ctx, name)
}

// ListMediationVersions returns stored version metadata for a mediation.
func (s *Service) ListMediationVersions(ctx context.Context, name string) ([]store.MediationVersion, error) {
	if _, err := s.store.GetMediation(ctx, name); err != nil {
		return nil, err
	}
	return s.store.ListMediationVersions(ctx, name)
}

// SetConfig creates or updates a property or encrypted secret and syncs it to NATS KV.
func (s *Service) SetConfig(
	ctx context.Context,
	scope, key, value string,
	isSecret bool,
	description, actor string,
) (*ConfigView, error) {
	if scope == "" {
		scope = "global"
	}
	if key == "" {
		return nil, fmt.Errorf("%w: config key must not be empty", ErrValidation)
	}

	storedVal := value
	if isSecret {
		enc, err := s.seal.Encrypt(value, scope+":"+key)
		if err != nil {
			return nil, fmt.Errorf("encrypting secret %s/%s: %w", scope, key, err)
		}
		storedVal = enc
	}

	saved, err := s.store.UpsertConfigEntry(ctx, store.ConfigEntry{
		Scope:       scope,
		Key:         key,
		ValueEnc:    storedVal,
		IsSecret:    isSecret,
		Description: description,
		UpdatedBy:   actor,
	})
	if err != nil {
		return nil, err
	}

	if err := s.broker.PutConfigRecord(ctx, broker.ConfigRecord{
		Scope:     saved.Scope,
		Key:       saved.Key,
		ValueEnc:  saved.ValueEnc,
		IsSecret:  saved.IsSecret,
		UpdatedAt: saved.UpdatedAt,
	}); err != nil {
		return nil, fmt.Errorf("publishing config to NATS KV: %w", err)
	}

	view := toConfigView(*saved)
	return &view, nil
}

// ListConfig returns API-safe config entries (secret values are always masked).
func (s *Service) ListConfig(ctx context.Context, scope string) ([]ConfigView, error) {
	entries, err := s.store.ListConfigEntries(ctx, scope)
	if err != nil {
		return nil, err
	}
	views := make([]ConfigView, 0, len(entries))
	for _, e := range entries {
		views = append(views, toConfigView(e))
	}
	return views, nil
}

// DeleteConfig deletes a config entry from storage and NATS KV.
func (s *Service) DeleteConfig(ctx context.Context, scope, key string) error {
	if err := s.store.DeleteConfigEntry(ctx, scope, key); err != nil {
		return err
	}
	return s.broker.DeleteConfigRecord(ctx, scope, key)
}

// ListEngines lists active engine heartbeats from NATS KV.
func (s *Service) ListEngines(ctx context.Context) ([]broker.EngineStatus, error) {
	return s.broker.ListEngineStatuses(ctx)
}

// Status builds an aggregated overview of the Siroq cluster.
func (s *Service) Status(ctx context.Context, version string) (*StatusSummary, error) {
	meds, err := s.store.ListMediations(ctx)
	if err != nil {
		return nil, err
	}
	engines, err := s.broker.ListEngineStatuses(ctx)
	if err != nil {
		return nil, err
	}
	return &StatusSummary{
		Status:     "ok",
		Version:    version,
		Mediations: meds,
		Engines:    engines,
	}, nil
}

// QueryAudit searches persisted audit exchanges using filter criteria and pagination.
func (s *Service) QueryAudit(ctx context.Context, filter store.AuditFilter) (*store.AuditPage, error) {
	return s.store.QueryAuditExchanges(ctx, filter)
}

// GetAudit retrieves a single audited exchange and its step history by ID.
func (s *Service) GetAudit(ctx context.Context, id string) (*store.AuditExchange, error) {
	if strings.TrimSpace(id) == "" {
		return nil, fmt.Errorf("%w: exchange id is required", ErrValidation)
	}
	return s.store.GetAuditExchange(ctx, id)
}

// GetAuditPayload returns the masked input or output payload bytes for an audited exchange,
// resolving Claim-Check references from NATS Object Store when externalized.
func (s *Service) GetAuditPayload(ctx context.Context, id, side string) ([]byte, error) {
	if strings.TrimSpace(id) == "" {
		return nil, fmt.Errorf("%w: exchange id is required", ErrValidation)
	}
	normalizedSide := strings.ToLower(strings.TrimSpace(side))
	if normalizedSide == "" {
		normalizedSide = "in"
	}
	if normalizedSide != "in" && normalizedSide != "out" {
		return nil, fmt.Errorf("%w: invalid payload side %q (must be 'in' or 'out')", ErrValidation, side)
	}

	ex, err := s.store.GetAuditExchange(ctx, id)
	if err != nil {
		return nil, err
	}

	if normalizedSide == "in" {
		if ex.BodyInRef != "" {
			return s.broker.GetPayload(ctx, ex.BodyInRef)
		}
		return ex.BodyInInline, nil
	}
	if ex.BodyOutRef != "" {
		return s.broker.GetPayload(ctx, ex.BodyOutRef)
	}
	return ex.BodyOutInline, nil
}

// ReplayAudit replays an audited exchange (with optional overrides) via the Replay Service.
func (s *Service) ReplayAudit(ctx context.Context, req replay.AuditReplayRequest) (*broker.ReplayResult, error) {
	if strings.TrimSpace(req.ExchangeID) == "" {
		return nil, fmt.Errorf("%w: exchange id is required", ErrValidation)
	}
	return s.replay.ReplayAuditExchange(ctx, req)
}

// ListDLQ inspects dead-lettered messages in SIROQ_DLQ ordered newest-first.
func (s *Service) ListDLQ(ctx context.Context, subject string, limit int) ([]broker.DLQMessage, error) {
	return s.replay.ListDLQ(ctx, subject, limit)
}

// GetDLQ retrieves a single message from SIROQ_DLQ by stream sequence.
func (s *Service) GetDLQ(ctx context.Context, seq uint64) (*broker.DLQMessage, error) {
	if seq == 0 {
		return nil, fmt.Errorf("%w: dlq sequence must be greater than zero", ErrValidation)
	}
	return s.replay.GetDLQ(ctx, seq)
}

// ReplayDLQ replays a dead-lettered message from SIROQ_DLQ.
func (s *Service) ReplayDLQ(ctx context.Context, req replay.DLQReplayRequest) (*broker.ReplayResult, error) {
	if req.Sequence == 0 {
		return nil, fmt.Errorf("%w: dlq sequence must be greater than zero", ErrValidation)
	}
	return s.replay.ReplayDLQMessage(ctx, req)
}

// ReplayDLQBatch replays a batch of messages from SIROQ_DLQ.
func (s *Service) ReplayDLQBatch(ctx context.Context, req replay.DLQBatchReplayRequest) (*replay.DLQBatchReplayResult, error) {
	return s.replay.ReplayDLQBatch(ctx, req)
}

// DeleteDLQ removes a single message from SIROQ_DLQ by stream sequence.
func (s *Service) DeleteDLQ(ctx context.Context, seq uint64) error {
	if seq == 0 {
		return fmt.Errorf("%w: dlq sequence must be greater than zero", ErrValidation)
	}
	return s.replay.DeleteDLQ(ctx, seq)
}

// PurgeDLQ removes all (or subject-matching) messages from SIROQ_DLQ.
func (s *Service) PurgeDLQ(ctx context.Context, subject string) error {
	return s.replay.PurgeDLQ(ctx, subject)
}

// ListStreams returns live JetStream stream metrics for Siroq's managed streams.
func (s *Service) ListStreams(ctx context.Context) ([]broker.StreamInfo, error) {
	return s.broker.ListStreams(ctx)
}

// ListStreamMessages inspects recent messages from a specific JetStream stream.
func (s *Service) ListStreamMessages(ctx context.Context, streamName, subject string, limit int) ([]broker.DLQMessage, error) {
	return s.broker.ListStreamMessages(ctx, streamName, subject, limit)
}

// GetStreamMessage retrieves a single message from any JetStream stream by sequence.
func (s *Service) GetStreamMessage(ctx context.Context, streamName string, seq uint64) (*broker.DLQMessage, error) {
	if strings.TrimSpace(streamName) == "" {
		return nil, fmt.Errorf("%w: stream name is required", ErrValidation)
	}
	if seq == 0 {
		return nil, fmt.Errorf("%w: sequence must be greater than zero", ErrValidation)
	}
	return s.broker.GetStreamMessage(ctx, streamName, seq)
}

// DeleteStreamMessage removes a single message from any JetStream stream by sequence.
func (s *Service) DeleteStreamMessage(ctx context.Context, streamName string, seq uint64) error {
	if strings.TrimSpace(streamName) == "" {
		return fmt.Errorf("%w: stream name is required", ErrValidation)
	}
	if seq == 0 {
		return fmt.Errorf("%w: sequence must be greater than zero", ErrValidation)
	}
	return s.broker.DeleteStreamMessage(ctx, streamName, seq)
}

// TransferStreamMessage copies or moves a message between JetStream streams/queues.
func (s *Service) TransferStreamMessage(ctx context.Context, req broker.TransferMessageRequest) (*broker.TransferMessageResult, error) {
	if strings.TrimSpace(req.SourceStream) == "" {
		return nil, fmt.Errorf("%w: source stream is required", ErrValidation)
	}
	if req.Sequence == 0 {
		return nil, fmt.Errorf("%w: sequence must be greater than zero", ErrValidation)
	}
	req.TargetSubject = strings.TrimSpace(req.TargetSubject)
	if req.TargetSubject == "" {
		return nil, fmt.Errorf("%w: target subject is required", ErrValidation)
	}
	res, err := s.broker.TransferStreamMessage(ctx, req)
	if err != nil {
		if strings.Contains(err.Error(), "invalid target subject") {
			return nil, fmt.Errorf("%w: %v", ErrValidation, err)
		}
		return nil, err
	}
	s.logger.Info("stream message transferred",
		"mode", res.Mode,
		"sourceStream", res.SourceStream,
		"sourceSeq", res.SourceSeq,
		"targetStream", res.TargetStream,
		"targetSubject", res.TargetSubject,
		"targetSeq", res.TargetSeq,
		"actor", req.Actor,
	)
	return res, nil
}

// AuditStats returns total and per-status counts of persisted audit exchanges.
func (s *Service) AuditStats(ctx context.Context) (*AuditStats, error) {
	all, err := s.store.QueryAuditExchanges(ctx, store.AuditFilter{Limit: 1})
	if err != nil {
		return nil, err
	}
	okPage, err := s.store.QueryAuditExchanges(ctx, store.AuditFilter{Status: store.AuditStatusOK, Limit: 1})
	if err != nil {
		return nil, err
	}
	errPage, err := s.store.QueryAuditExchanges(ctx, store.AuditFilter{Status: store.AuditStatusError, Limit: 1})
	if err != nil {
		return nil, err
	}
	dlqPage, err := s.store.QueryAuditExchanges(ctx, store.AuditFilter{Status: store.AuditStatusDLQ, Limit: 1})
	if err != nil {
		return nil, err
	}
	repPage, err := s.store.QueryAuditExchanges(ctx, store.AuditFilter{Status: store.AuditStatusReplayed, Limit: 1})
	if err != nil {
		return nil, err
	}
	return &AuditStats{
		Total:    all.Total,
		OK:       okPage.Total,
		Error:    errPage.Total,
		DLQ:      dlqPage.Total,
		Replayed: repPage.Total,
	}, nil
}

// GetMediationBundle loads a stored mediation version (or its active version when version == ""),
// unpacks its ZIP archive, and builds secret-free AST graphs for every route file.
func (s *Service) GetMediationBundle(ctx context.Context, name, version string) (*MediationBundleDetail, error) {
	med, err := s.store.GetMediation(ctx, name)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(version) == "" {
		version = med.ActiveVersion
	}
	ver, err := s.store.GetMediationVersion(ctx, name, version)
	if err != nil {
		return nil, err
	}
	parsed, err := bundle.ParseArchive(ver.BundleZip)
	if err != nil {
		return nil, fmt.Errorf("parsing stored bundle %s@%s: %w", name, version, err)
	}

	routeFiles := make([]RouteFileGraph, 0, len(parsed.Routes))
	var allRoutes []*yamldsl.RouteSpec
	for _, rf := range parsed.SortedRouteNames() {
		raw := parsed.Routes[rf]
		graph, gErr := yamldsl.ParseGraph(bytes.NewReader(raw))
		if gErr != nil {
			graph = &yamldsl.Graph{}
		}
		routeFiles = append(routeFiles, RouteFileGraph{
			File:  rf,
			YAML:  string(raw),
			Graph: graph,
		})
		allRoutes = append(allRoutes, graph.Routes...)
	}

	scriptMap := parsed.ScriptFiles()
	scriptNames := parsed.SortedScriptNames()
	scriptFiles := make([]ScriptFileSource, 0, len(scriptNames))
	for _, sf := range scriptNames {
		scriptFiles = append(scriptFiles, ScriptFileSource{
			File:   sf,
			Source: string(scriptMap[sf]),
		})
	}

	return &MediationBundleDetail{
		Mediation:   *med,
		Version:     *ver,
		Bundle:      parsed,
		RouteFiles:  routeFiles,
		ScriptFiles: scriptFiles,
		AllRoutes:   allRoutes,
	}, nil
}

// ValidateBundleFiles packs in-memory bundle files and dry-run validates them without persisting.
func (s *Service) ValidateBundleFiles(ctx context.Context, files map[string][]byte) (*bundle.Bundle, []string, error) {
	packed, err := bundle.PackFiles(files)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrValidation, err)
	}
	return s.ValidateArchive(ctx, packed.Archive)
}

// DeployBundleFiles packs in-memory bundle files, validates them, and hot-deploys the bundle.
func (s *Service) DeployBundleFiles(ctx context.Context, files map[string][]byte, actor string) (*DeployResult, error) {
	packed, err := bundle.PackFiles(files)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrValidation, err)
	}
	return s.DeployArchive(ctx, packed.Archive, actor)
}

// CreateSDKKeyParams configures a new scoped SDK API key.
type CreateSDKKeyParams struct {
	Name             string    `json:"name"`
	SourceApp        string    `json:"sourceApp,omitempty"`
	AllowedPublish   []string  `json:"allowedPublish,omitempty"`
	AllowedSubscribe []string  `json:"allowedSubscribe,omitempty"`
	ExpiresAt        time.Time `json:"expiresAt,omitempty"`
}

// CreateSDKKeyResult returns the one-time raw API key and its stored policy.
type CreateSDKKeyResult struct {
	APIKey string            `json:"apiKey"`
	Policy gateway.KeyPolicy `json:"policy"`
}

// CreateSDKKey mints a new srq_... API key, stores its hashed policy in NATS KV
// so all Gateway nodes pick it up live, and returns the cleartext key once.
func (s *Service) CreateSDKKey(ctx context.Context, p CreateSDKKeyParams) (*CreateSDKKeyResult, error) {
	name := strings.TrimSpace(p.Name)
	if name == "" {
		return nil, fmt.Errorf("%w: api key name is required", ErrValidation)
	}
	rawKey, keyHash, err := gateway.GenerateAPIKey()
	if err != nil {
		return nil, err
	}
	pol := gateway.KeyPolicy{
		ID:               uuid.NewString(),
		Name:             name,
		KeyHash:          keyHash,
		SourceApp:        strings.TrimSpace(p.SourceApp),
		AllowedPublish:   p.AllowedPublish,
		AllowedSubscribe: p.AllowedSubscribe,
		Enabled:          true,
		ExpiresAt:        p.ExpiresAt,
	}
	rawJSON, err := json.Marshal(pol)
	if err != nil {
		return nil, fmt.Errorf("marshaling sdk key policy: %w", err)
	}
	if _, err := s.broker.ConfigKV().Put(ctx, gateway.KVKeyPrefix+keyHash, rawJSON); err != nil {
		return nil, fmt.Errorf("storing sdk key policy in KV: %w", err)
	}
	s.logger.Info("SDK API key created", "name", pol.Name, "sourceApp", pol.SourceApp)
	return &CreateSDKKeyResult{APIKey: rawKey, Policy: pol}, nil
}

// ListSDKKeys returns all active SDK API key policies (never cleartext keys).
func (s *Service) ListSDKKeys(ctx context.Context) ([]gateway.KeyPolicy, error) {
	keys, err := s.broker.ConfigKV().Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return []gateway.KeyPolicy{}, nil
		}
		return nil, fmt.Errorf("listing sdk keys: %w", err)
	}
	out := []gateway.KeyPolicy{}
	for _, k := range keys {
		if !strings.HasPrefix(k, gateway.KVKeyPrefix) {
			continue
		}
		entry, err := s.broker.ConfigKV().Get(ctx, k)
		if err != nil {
			continue
		}
		var pol gateway.KeyPolicy
		if json.Unmarshal(entry.Value(), &pol) == nil && pol.KeyHash != "" {
			out = append(out, pol)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// RevokeSDKKey deletes an SDK API key policy by its hash (propagating live to all gateways).
func (s *Service) RevokeSDKKey(ctx context.Context, keyHash string) error {
	keyHash = strings.TrimSpace(keyHash)
	if keyHash == "" {
		return fmt.Errorf("%w: key hash is required", ErrValidation)
	}
	kvKey := gateway.KVKeyPrefix + keyHash
	if _, err := s.broker.ConfigKV().Get(ctx, kvKey); err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return fmt.Errorf("sdk key %s: %w", keyHash, store.ErrNotFound)
		}
		return err
	}
	if err := s.broker.ConfigKV().Delete(ctx, kvKey); err != nil {
		return fmt.Errorf("revoking sdk key %s: %w", keyHash, err)
	}
	return nil
}

// CreateUserParams configures a new local or OIDC-provisioned Siroq user.
type CreateUserParams struct {
	Username    string `json:"username"`
	Email       string `json:"email,omitempty"`
	Password    string `json:"password,omitempty"`
	Role        string `json:"role"`
	OIDCSubject string `json:"oidcSubject,omitempty"`
	Enabled     *bool  `json:"enabled,omitempty"`
}

// UserView is the API-safe representation of a Siroq user (never exposes PasswordHash).
type UserView struct {
	ID          string    `json:"id"`
	Username    string    `json:"username"`
	Email       string    `json:"email"`
	Role        string    `json:"role"`
	OIDCSubject string    `json:"oidcSubject,omitempty"`
	Enabled     bool      `json:"enabled"`
	CreatedAt   time.Time `json:"createdAt"`
}

func toUserView(u store.User) UserView {
	return UserView{
		ID:          u.ID,
		Username:    u.Username,
		Email:       u.Email,
		Role:        u.Role,
		OIDCSubject: u.OIDCSubject,
		Enabled:     u.Enabled,
		CreatedAt:   u.CreatedAt,
	}
}

// CreateUser creates or updates a Siroq user with Argon2id password hashing and validated RBAC role.
func (s *Service) CreateUser(ctx context.Context, p CreateUserParams) (*UserView, error) {
	username := strings.TrimSpace(p.Username)
	if username == "" {
		return nil, fmt.Errorf("%w: username is required", ErrValidation)
	}
	role, err := auth.NormalizeRole(p.Role)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrValidation, err)
	}
	var passwordHash string
	if p.Password != "" {
		hash, err := auth.HashPassword(p.Password)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrValidation, err)
		}
		passwordHash = hash
	} else if existing, err := s.store.GetUserByUsername(ctx, username); err == nil {
		passwordHash = existing.PasswordHash
	} else if strings.TrimSpace(p.OIDCSubject) == "" {
		return nil, fmt.Errorf("%w: password is required for local users", ErrValidation)
	}

	enabled := true
	if p.Enabled != nil {
		enabled = *p.Enabled
	}

	saved, err := s.store.UpsertUser(ctx, store.User{
		Username:     username,
		Email:        strings.TrimSpace(p.Email),
		PasswordHash: passwordHash,
		Role:         string(role),
		OIDCSubject:  strings.TrimSpace(p.OIDCSubject),
		Enabled:      enabled,
	})
	if err != nil {
		return nil, err
	}
	v := toUserView(*saved)
	return &v, nil
}

// ListUsers returns all Siroq users (without password hashes).
func (s *Service) ListUsers(ctx context.Context) ([]UserView, error) {
	users, err := s.store.ListUsers(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]UserView, 0, len(users))
	for _, u := range users {
		out = append(out, toUserView(u))
	}
	return out, nil
}

// DeleteUser removes a Siroq user by username.
func (s *Service) DeleteUser(ctx context.Context, username string) error {
	username = strings.TrimSpace(username)
	if username == "" {
		return fmt.Errorf("%w: username is required", ErrValidation)
	}
	return s.store.DeleteUser(ctx, username)
}

// UpsertAlertRule validates and persists a native alerting rule.
func (s *Service) UpsertAlertRule(ctx context.Context, rule store.AlertRule) (*store.AlertRule, error) {
	rule.Name = strings.TrimSpace(rule.Name)
	if rule.Name == "" {
		return nil, fmt.Errorf("%w: alert rule name is required", ErrValidation)
	}
	switch strings.TrimSpace(rule.ConditionType) {
	case alerting.ConditionDLQDepth, alerting.ConditionEngineOffline, alerting.ConditionMediationFailed, alerting.ConditionErrorRate:
	default:
		return nil, fmt.Errorf("%w: unsupported conditionType %q", ErrValidation, rule.ConditionType)
	}
	if strings.TrimSpace(rule.ID) == "" {
		rule.ID = uuid.NewString()
	}
	if rule.CooldownSec < 0 {
		return nil, fmt.Errorf("%w: cooldownSec must be >= 0", ErrValidation)
	}
	if rule.ThresholdJSON == "" {
		rule.ThresholdJSON = "{}"
	}
	if rule.ChannelsJSON == "" {
		rule.ChannelsJSON = "[]"
	}
	return s.store.UpsertAlertRule(ctx, rule)
}

// ListAlertRules returns all configured alerting rules.
func (s *Service) ListAlertRules(ctx context.Context) ([]store.AlertRule, error) {
	return s.store.ListAlertRules(ctx)
}

// DeleteAlertRule removes an alerting rule by ID.
func (s *Service) DeleteAlertRule(ctx context.Context, id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return fmt.Errorf("%w: alert rule id is required", ErrValidation)
	}
	return s.store.DeleteAlertRule(ctx, id)
}

// ListAlertEvents returns recent triggered alert events.
func (s *Service) ListAlertEvents(ctx context.Context, limit int) ([]store.AlertEvent, error) {
	if limit <= 0 {
		limit = 50
	}
	return s.store.ListAlertEvents(ctx, limit)
}

func toConfigView(e store.ConfigEntry) ConfigView {
	val := e.ValueEnc
	if e.IsSecret {
		val = "********"
	}
	return ConfigView{
		Scope:       e.Scope,
		Key:         e.Key,
		Value:       val,
		IsSecret:    e.IsSecret,
		Description: e.Description,
		UpdatedBy:   e.UpdatedBy,
		UpdatedAt:   e.UpdatedAt,
	}
}

type mapLookup map[string]broker.ConfigRecord

func (m mapLookup) Lookup(scope, key string) (broker.ConfigRecord, bool) {
	rec, ok := m[scope+":"+key]
	return rec, ok
}

func (s *Service) buildStoreLookup(ctx context.Context) (engine.ConfigLookup, error) {
	entries, err := s.store.ListConfigEntries(ctx, "")
	if err != nil {
		return nil, fmt.Errorf("loading config for validation: %w", err)
	}
	m := make(mapLookup, len(entries))
	for _, e := range entries {
		m[e.Scope+":"+e.Key] = broker.ConfigRecord{
			Scope:     e.Scope,
			Key:       e.Key,
			ValueEnc:  e.ValueEnc,
			IsSecret:  e.IsSecret,
			UpdatedAt: e.UpdatedAt,
		}
	}
	return m, nil
}
