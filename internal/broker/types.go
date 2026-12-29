package broker

import (
	"errors"
	"strings"
	"time"
	"unicode"
)

// ErrNotFound is returned when an object store payload or DLQ message does not exist.
var ErrNotFound = errors.New("not found")

const (
	// Stream names provisioned by Siroq.
	StreamMessages = "SIROQ_MSG"
	StreamDLQ      = "SIROQ_DLQ"
	StreamAudit    = "SIROQ_AUDIT"
	StreamEvents   = "SIROQ_EVENTS"

	// KV bucket names provisioned by Siroq.
	KVBundles      = "siroq_bundles"
	KVConfig       = "siroq_config"
	KVEngines      = "siroq_engines"
	KVLocks        = "siroq_locks"
	KVAggregations = "siroq_aggregations"

	// Object Store bucket name for large payloads.
	ObjPayloads = "siroq_payloads"
)

// BundleDeployment is the desired state stored in KV bucket siroq_bundles
// under key "<targetGroup>.<mediationName>".
type BundleDeployment struct {
	MediationName string    `json:"mediationName"`
	TargetGroup   string    `json:"targetGroup"`
	Version       string    `json:"version"`
	DesiredState  string    `json:"desiredState"` // DEPLOYED | STOPPED
	Checksum      string    `json:"checksum"`
	Archive       []byte    `json:"archive"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

// ConfigRecord is synced in KV bucket siroq_config under key "<scope>.<key>".
// Secrets are stored encrypted (AES-256-GCM) so cleartext never transits in KV.
type ConfigRecord struct {
	Scope     string    `json:"scope"` // "global" or mediation name
	Key       string    `json:"key"`
	ValueEnc  string    `json:"valueEnc"`
	IsSecret  bool      `json:"isSecret"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// EngineStatus is published periodically into KV bucket siroq_engines (with TTL).
type EngineStatus struct {
	EngineID   string           `json:"engineId"`
	Group      string           `json:"group"`
	Version    string           `json:"version"`
	StartedAt  time.Time        `json:"startedAt"`
	LastSeen   time.Time        `json:"lastSeen"`
	Mediations []MediationState `json:"mediations"`
}

// MediationState reports the live runtime state of a single bundle on an engine.
type MediationState struct {
	Name      string    `json:"name"`
	Version   string    `json:"version"`
	Checksum  string    `json:"checksum"`
	State     string    `json:"state"` // RUNNING | STANDBY | STOPPED | FAILED
	Role      string    `json:"role,omitempty"` // ACTIVE | LEADER | STANDBY
	Routes    []string  `json:"routes"`
	LastError string    `json:"lastError,omitempty"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// ReplayCommand is sent over NATS Core RPC to re-execute a mediation route exchange.
type ReplayCommand struct {
	MediationName    string            `json:"mediationName"`
	RouteID          string            `json:"routeId"`
	CorrelationID    string            `json:"correlationId,omitempty"`
	ParentExchangeID string            `json:"parentExchangeId,omitempty"`
	ReplayedBy       string            `json:"replayedBy,omitempty"`
	Reason           string            `json:"reason,omitempty"`
	Headers          map[string]string `json:"headers,omitempty"`
	Body             []byte            `json:"body,omitempty"`
	BodyRef          string            `json:"bodyRef,omitempty"`
}

// ReplayResult is returned by an engine handling a ReplayCommand RPC.
type ReplayResult struct {
	ExchangeID    string `json:"exchangeId"`
	CorrelationID string `json:"correlationId"`
	EngineID      string `json:"engineId"`
	MediationName string `json:"mediationName"`
	RouteID       string `json:"routeId"`
	Status        string `json:"status"` // OK | ERROR
	Error         string `json:"error,omitempty"`
	DurationMs    int64  `json:"durationMs"`
}

// DLQMessage represents a dead-lettered message inspected from SIROQ_DLQ.
type DLQMessage struct {
	Sequence      uint64            `json:"sequence"`
	Subject       string            `json:"subject"`
	Timestamp     time.Time         `json:"timestamp"`
	MediationName string            `json:"mediationName,omitempty"`
	RouteID       string            `json:"routeId,omitempty"`
	ExchangeID    string            `json:"exchangeId,omitempty"`
	CorrelationID string            `json:"correlationId,omitempty"`
	Error         string            `json:"error,omitempty"`
	DeliveryCount int               `json:"deliveryCount,omitempty"`
	Headers       map[string]string `json:"headers,omitempty"`
	Body          []byte            `json:"body,omitempty"`
	BodySize      int               `json:"bodySize"`
}

// StreamInfo summarizes the live JetStream state of a Siroq stream.
type StreamInfo struct {
	Name      string    `json:"name"`
	Subjects  []string  `json:"subjects"`
	Messages  uint64    `json:"messages"`
	Bytes     uint64    `json:"bytes"`
	FirstSeq  uint64    `json:"firstSeq"`
	LastSeq   uint64    `json:"lastSeq"`
	Consumers int       `json:"consumers"`
	FirstTime time.Time `json:"firstTime,omitempty"`
	LastTime  time.Time `json:"lastTime,omitempty"`
}

// AuditSubject returns the JetStream subject for audit events of a mediation route.
func AuditSubject(mediation, route string) string {
	return "siroq.audit.v1." + sanitizeSubjectToken(mediation) + "." + sanitizeSubjectToken(route)
}

// DLQSubject returns the JetStream subject for dead-letter messages of a mediation route.
func DLQSubject(mediation, route string) string {
	return "siroq.dlq." + sanitizeSubjectToken(mediation) + "." + sanitizeSubjectToken(route)
}

// GroupReplaySubject returns the NATS Core RPC subject for replaying to an engine group.
func GroupReplaySubject(group string) string {
	return "siroq.ctrl.group." + sanitizeSubjectToken(group) + ".replay"
}

// EngineReplaySubject returns the NATS Core RPC subject for replaying to a specific engine.
func EngineReplaySubject(engineID string) string {
	return "siroq.ctrl.engine." + sanitizeSubjectToken(engineID) + ".replay"
}

func sanitizeSubjectToken(token string) string {
	if strings.TrimSpace(token) == "" {
		return "unknown"
	}
	var b strings.Builder
	b.Grow(len(token))
	for _, r := range token {
		switch {
		case r <= 0x20 || r == 0x7f || unicode.IsSpace(r) || unicode.IsControl(r):
			b.WriteByte('_')
		case r == '.' || r == '*' || r == '>' || r == '/' || r == '\\':
			b.WriteByte('_')
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}
