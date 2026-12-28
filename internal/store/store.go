package store

import (
	"context"
	"errors"
	"time"
)

// ErrNotFound is returned when a requested entity does not exist in storage.
var ErrNotFound = errors.New("not found")

// ErrConflict is returned on unique constraint violations (e.g. duplicate version).
var ErrConflict = errors.New("conflict")

const (
	StatusDeployed = "DEPLOYED"
	StatusStopped  = "STOPPED"

	AuditStatusOK       = "OK"
	AuditStatusError    = "ERROR"
	AuditStatusDLQ      = "DLQ"
	AuditStatusReplayed = "REPLAYED"
)

// Mediation represents a registered mediation and its active version metadata.
type Mediation struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Description   string    `json:"description"`
	TargetGroup   string    `json:"targetGroup"`
	Status        string    `json:"status"` // DEPLOYED | STOPPED
	ActiveVersion string    `json:"activeVersion"`
	CreatedAt     time.Time `json:"createdAt"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

// MediationVersion stores an immutable versioned bundle snapshot.
type MediationVersion struct {
	ID             string    `json:"id"`
	MediationID    string    `json:"mediationId"`
	MediationName  string    `json:"mediationName"`
	Version        string    `json:"version"`
	ManifestYAML   string    `json:"manifestYaml"`
	BundleZip      []byte    `json:"-"`
	ChecksumSHA256 string    `json:"checksumSha256"`
	CreatedBy      string    `json:"createdBy"`
	CreatedAt      time.Time `json:"createdAt"`
}

// ConfigEntry stores a global or mediation-scoped configuration property or encrypted secret.
type ConfigEntry struct {
	ID          string    `json:"id"`
	Scope       string    `json:"scope"` // "global" or mediation name
	Key         string    `json:"key"`
	ValueEnc    string    `json:"-"` // plaintext for non-secrets, AES-GCM ciphertext for secrets
	IsSecret    bool      `json:"isSecret"`
	Description string    `json:"description"`
	UpdatedBy   string    `json:"updatedBy"`
	UpdatedAt   time.Time `json:"updatedAt"`
}

// DeployMediationParams bundles fields required to save and activate a new mediation version.
type DeployMediationParams struct {
	Name           string
	Description    string
	TargetGroup    string
	Version        string
	ManifestYAML   string
	BundleZip      []byte
	ChecksumSHA256 string
	CreatedBy      string
}

// AuditExchange represents a single persisted mediation exchange execution record.
type AuditExchange struct {
	ID               string            `json:"id"`
	CorrelationID    string            `json:"correlationId"`
	ParentExchangeID string            `json:"parentExchangeId,omitempty"`
	MediationName    string            `json:"mediationName"`
	MediationVersion string            `json:"mediationVersion"`
	RouteID          string            `json:"routeId"`
	EngineID         string            `json:"engineId"`
	SourceApp        string            `json:"sourceApp,omitempty"`
	MessageType      string            `json:"messageType,omitempty"`
	Status           string            `json:"status"` // OK | ERROR | DLQ | REPLAYED
	StartedAt        time.Time         `json:"startedAt"`
	DurationMs       int64             `json:"durationMs"`
	FromURI          string            `json:"fromUri,omitempty"`
	ErrorType        string            `json:"errorType,omitempty"`
	ErrorMessage     string            `json:"errorMessage,omitempty"`
	HeadersIn        map[string]string `json:"headersIn,omitempty"`
	HeadersOut       map[string]string `json:"headersOut,omitempty"`
	BodyInInline     []byte            `json:"bodyInInline,omitempty"`
	BodyInRef        string            `json:"bodyInRef,omitempty"`
	BodyInSize       int64             `json:"bodyInSize"`
	BodyOutInline    []byte            `json:"bodyOutInline,omitempty"`
	BodyOutRef       string            `json:"bodyOutRef,omitempty"`
	BodyOutSize      int64             `json:"bodyOutSize"`
	ReplayedBy       string            `json:"replayedBy,omitempty"`
	CreatedAt        time.Time         `json:"createdAt"`
	Steps            []AuditStep       `json:"steps,omitempty"`
}

// AuditStep represents a single processor/endpoint step recorded for an audited exchange.
type AuditStep struct {
	ID           string    `json:"id"`
	ExchangeID   string    `json:"exchangeId"`
	StepIndex    int       `json:"stepIndex"`
	ProcessorID  string    `json:"processorId"`
	EndpointURI  string    `json:"endpointUri,omitempty"`
	Status       string    `json:"status"` // OK | ERROR
	DurationMs   int64     `json:"durationMs"`
	ErrorMessage string    `json:"errorMessage,omitempty"`
	CreatedAt    time.Time `json:"createdAt"`
}

// AuditFilter defines query predicates and pagination parameters for audit exchanges.
type AuditFilter struct {
	CorrelationID    string
	ParentExchangeID string
	MediationName    string
	RouteID          string
	EngineID         string
	SourceApp        string
	MessageType      string
	Status           string
	From             time.Time
	To               time.Time
	HeaderKey        string
	HeaderValue      string
	Search           string
	Limit            int
	Offset           int
}

// AuditPage holds a paginated slice of audit exchanges and the total matching row count.
type AuditPage struct {
	Exchanges []AuditExchange `json:"exchanges"`
	Total     int64           `json:"total"`
}

// PurgeResult summarizes deleted audit exchanges and orphaned external payload references.
type PurgeResult struct {
	DeletedExchanges   int64    `json:"deletedExchanges"`
	DeletedPayloadRefs []string `json:"deletedPayloadRefs,omitempty"`
}

// User represents a local or OIDC-provisioned Siroq operator/admin/viewer account.
type User struct {
	ID           string    `json:"id"`
	Username     string    `json:"username"`
	Email        string    `json:"email"`
	PasswordHash string    `json:"-"`
	Role         string    `json:"role"` // Admin | Operator | Viewer
	OIDCSubject  string    `json:"oidcSubject,omitempty"`
	Enabled      bool      `json:"enabled"`
	CreatedAt    time.Time `json:"createdAt"`
}

// AlertRule defines an operational alerting rule evaluated by Siroq's alerting engine.
type AlertRule struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	ConditionType string    `json:"conditionType"` // dlq_depth | engine_offline | mediation_failed | error_rate
	ThresholdJSON string    `json:"thresholdJson"`
	ChannelsJSON  string    `json:"channelsJson"`
	Enabled       bool      `json:"enabled"`
	CooldownSec   int       `json:"cooldownSec"`
	CreatedAt     time.Time `json:"createdAt"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

// AlertEvent records a triggered (and optionally resolved) alert notification.
type AlertEvent struct {
	ID          string     `json:"id"`
	RuleID      string     `json:"ruleId"`
	Severity    string     `json:"severity"` // info | warning | critical
	Summary     string     `json:"summary"`
	PayloadJSON string     `json:"payloadJson"`
	TriggeredAt time.Time  `json:"triggeredAt"`
	ResolvedAt  *time.Time `json:"resolvedAt,omitempty"`
}

// Store defines the persistence contract implemented by SQLite (Phase 1) and PostgreSQL (Phase 2).
type Store interface {
	Close() error

	// Mediations & versions
	DeployMediationVersion(ctx context.Context, p DeployMediationParams) (*Mediation, *MediationVersion, error)
	GetMediation(ctx context.Context, name string) (*Mediation, error)
	ListMediations(ctx context.Context) ([]Mediation, error)
	ListMediationVersions(ctx context.Context, mediationName string) ([]MediationVersion, error)
	GetMediationVersion(ctx context.Context, mediationName, version string) (*MediationVersion, error)
	SetMediationActiveVersion(ctx context.Context, mediationName, version, status string) (*Mediation, *MediationVersion, error)
	SetMediationStatus(ctx context.Context, mediationName, status string) (*Mediation, error)
	DeleteMediation(ctx context.Context, mediationName string) error

	// Config & encrypted secrets
	UpsertConfigEntry(ctx context.Context, entry ConfigEntry) (*ConfigEntry, error)
	GetConfigEntry(ctx context.Context, scope, key string) (*ConfigEntry, error)
	ListConfigEntries(ctx context.Context, scope string) ([]ConfigEntry, error)
	DeleteConfigEntry(ctx context.Context, scope, key string) error

	// Audit exchanges & steps
	InsertAuditBatch(ctx context.Context, exchanges []AuditExchange) error
	GetAuditExchange(ctx context.Context, id string) (*AuditExchange, error)
	QueryAuditExchanges(ctx context.Context, filter AuditFilter) (*AuditPage, error)
	CountAuditByStatus(ctx context.Context) (map[string]int64, error)
	MarkAuditExchangeReplayed(ctx context.Context, id, replayedBy string) error
	PurgeAuditBefore(ctx context.Context, cutoff time.Time, mediationName string) (*PurgeResult, error)

	// Users (RBAC & OIDC)
	UpsertUser(ctx context.Context, user User) (*User, error)
	GetUserByUsername(ctx context.Context, username string) (*User, error)
	GetUserByOIDCSubject(ctx context.Context, subject string) (*User, error)
	ListUsers(ctx context.Context) ([]User, error)
	DeleteUser(ctx context.Context, username string) error

	// Alerting rules & events
	UpsertAlertRule(ctx context.Context, rule AlertRule) (*AlertRule, error)
	ListAlertRules(ctx context.Context) ([]AlertRule, error)
	DeleteAlertRule(ctx context.Context, id string) error
	InsertAlertEvent(ctx context.Context, evt AlertEvent) (*AlertEvent, error)
	ListAlertEvents(ctx context.Context, limit int) ([]AlertEvent, error)
}
