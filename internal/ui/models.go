package ui

import (
	"sort"
	"time"

	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/store"
)

// PageMeta describes shared layout chrome metadata.
type PageMeta struct {
	Title     string
	ActiveNav string // dashboard | mediations | audit | dlq | engines | config
	Version   string
}

// DashboardData holds all telemetry rendered on the real-time dashboard.
type DashboardData struct {
	Meta             PageMeta
	Engines          []broker.EngineStatus
	Mediations       []store.Mediation
	Streams          []broker.StreamInfo
	AuditStats       controlplane.AuditStats
	RecentAudit      []store.AuditExchange
	ActiveRoutes     int
	RunningBundles   int
	FailedBundles    int
	DLQDepth         uint64
	UpdatedAt        time.Time
}

// MediationListItem merges persisted mediation config with live runtime engine status.
type MediationListItem struct {
	Mediation     store.Mediation
	RunningNodes  int
	FailedNodes   int
	Routes        []string
	LastError     string
}

// MediationsPageData drives /ui/mediations.
type MediationsPageData struct {
	Meta         PageMeta
	Items        []MediationListItem
	DefaultYAML  string
	DefaultRoute string
}

// MediationDetailData drives /ui/mediations/{name}.
type MediationDetailData struct {
	Meta         PageMeta
	Mediation    store.Mediation
	Versions     []store.MediationVersion
	ActiveDetail *controlplane.MediationBundleDetail
	Graphs       []RenderedRouteGraph
	EngineStates []EngineMediationRow
	ManifestYAML string
	RouteFiles   []controlplane.RouteFileGraph
	ScriptFiles  []controlplane.ScriptFileSource
	DiffFrom     string
	DiffTo       string
	DiffLines    []DiffLine
}

// EngineMediationRow associates an engine node with its runtime status for one mediation.
type EngineMediationRow struct {
	EngineID string
	Group    string
	State    broker.MediationState
}

// ValidationFeedback reports dry-run validation results inline in the YAML editor.
type ValidationFeedback struct {
	Valid       bool
	Name        string
	Version     string
	TargetGroup string
	Routes      []string
	Error       string
}

// HeaderPair is a deterministically sorted key-value header pair for templates.
type HeaderPair struct {
	Key   string
	Value string
}

func sortHeaders(m map[string]string) []HeaderPair {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]HeaderPair, 0, len(keys))
	for _, k := range keys {
		out = append(out, HeaderPair{Key: k, Value: m[k]})
	}
	return out
}

// AuditExplorerData drives /ui/audit.
type AuditExplorerData struct {
	Meta       PageMeta
	Filter     store.AuditFilter
	FromRaw    string
	ToRaw      string
	Page       store.AuditPage
	Mediations []store.Mediation
}

// AuditDetailData drives the slide-over audit exchange inspector drawer.
type AuditDetailData struct {
	Exchange         store.AuditExchange
	BodyInRaw        string
	BodyInFormatted  string
	BodyInKind       string
	BodyOutFormatted string
	BodyOutKind      string
	DiffLines        []DiffLine
	HasDiff          bool
	InHeaders        []HeaderPair
	OutHeaders       []HeaderPair
	Children         []store.AuditExchange
}

// DLQExplorerData drives /ui/dlq.
type DLQExplorerData struct {
	Meta           PageMeta
	Streams        []broker.StreamInfo
	SelectedStream string
	SubjectFilter  string
	Messages       []broker.DLQMessage
	DLQTotal       uint64
	Mediations     []store.Mediation
}

// DLQDetailData drives the slide-over queue/DLQ message inspector drawer.
type DLQDetailData struct {
	StreamName       string
	SubjectFilter    string
	Message          broker.DLQMessage
	BodyRaw          string
	BodyFormatted    string
	BodyKind         string
	Headers          []HeaderPair
	DefaultTarget    string
	SuggestedTargets []string
}

// EnginesFleetData drives /ui/engines.
type EnginesFleetData struct {
	Meta            PageMeta
	Engines         []broker.EngineStatus
	TotalMediations int
	TotalRoutes     int
}

// ConfigPageData drives /ui/config.
type ConfigPageData struct {
	Meta        PageMeta
	Entries     []controlplane.ConfigView
	ScopeFilter string
	Mediations  []store.Mediation
}

// ActionAlert renders inline success or error banners inside HTMX responses.
type ActionAlert struct {
	Kind       string // ok | error
	Title      string
	Message    string
	LinkHref   string
	LinkLabel  string
	OpenDrawer bool
	DrawerURL  string
}
