package ui

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/a-h/templ"
	"github.com/tranchida/siroq/internal/auth"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/replay"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/static"
)

const (
	defaultManifestTemplate = `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: sample-flow
  version: 1.0.0
  description: "Exemple de médiation déployée depuis la console Web"
spec:
  targetGroup: default
  audit:
    level: FULL
    maxPayloadBytes: 131072
    retentionDays: 30
    maskHeaders: ["Authorization", "X-Api-Key"]
    maskJsonPaths: ["$.customer.iban"]
`
	defaultRouteTemplate = `- route:
    id: sample-route
    from:
      uri: "timer:sample?period=10000&repeatCount=1"
      steps:
        - setBody:
            constant: '{"message":"hello from Siroq console","customer":{"iban":"FR76123456789"}}'
        - setHeader:
            name: "Authorization"
            constant: "Bearer secret-demo-token"
        - to: "mock:sample-out"
`
)

// Handler serves the embedded SSR Web Console (/ui/...) and static assets (/static/...).
type Handler struct {
	svc     *controlplane.Service
	broker  *broker.Broker
	version string
	logger  *slog.Logger
	mux     *http.ServeMux
}

// NewHandler creates the embedded Siroq Web Console HTTP handler.
func NewHandler(svc *controlplane.Service, brk *broker.Broker, version string, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	if version == "" {
		version = "0.3.0-dev"
	}

	h := &Handler{
		svc:     svc,
		broker:  brk,
		version: version,
		logger:  logger.With("component", "ui"),
		mux:     http.NewServeMux(),
	}

	// Static embedded assets
	staticFS := http.FileServer(http.FS(static.FS))
	h.mux.Handle("GET /static/", http.StripPrefix("/static/", cacheStaticMiddleware(staticFS)))

	// Root redirect -> Console Dashboard
	h.mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ui/", http.StatusFound)
	})
	h.mux.HandleFunc("GET /ui", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ui/", http.StatusFound)
	})

	// Authentication (Local + OIDC login/logout)
	h.mux.HandleFunc("GET /ui/login", h.handleLoginPage)
	h.mux.HandleFunc("POST /ui/login", h.handleLoginSubmit)
	h.mux.HandleFunc("POST /ui/logout", h.handleLogout)

	// Dashboard & Real-time SSE
	h.mux.HandleFunc("GET /ui/{$}", h.handleDashboard)
	h.mux.HandleFunc("GET /ui/events/stream", h.handleEventsStream)

	// Mediations, SVG Graph, CodeMirror YAML editor, Dry-run Validate, Versions & Diff
	h.mux.HandleFunc("GET /ui/mediations", h.handleMediationsPage)
	h.mux.HandleFunc("GET /ui/mediations/table", h.handleMediationsTable)
	h.mux.HandleFunc("POST /ui/mediations/validate", h.handleValidateYAML)
	h.mux.HandleFunc("POST /ui/mediations/deploy", h.handleDeployYAML)
	h.mux.HandleFunc("POST /ui/mediations/deploy-zip", h.handleDeployZIP)
	h.mux.HandleFunc("GET /ui/mediations/{name}", h.handleMediationDetail)
	h.mux.HandleFunc("GET /ui/mediations/{name}/engines", h.handleMediationEnginesPartial)
	h.mux.HandleFunc("GET /ui/mediations/{name}/node", h.handleMediationNodeInspect)
	h.mux.HandleFunc("GET /ui/mediations/{name}/diff", h.handleMediationDiff)
	h.mux.HandleFunc("POST /ui/mediations/{name}/start", h.handleMediationStart)
	h.mux.HandleFunc("POST /ui/mediations/{name}/stop", h.handleMediationStop)
	h.mux.HandleFunc("POST /ui/mediations/{name}/rollback", h.handleMediationRollback)
	h.mux.HandleFunc("DELETE /ui/mediations/{name}", h.handleMediationDelete)

	// Audit Explorer, Detail Drawer & Replay
	h.mux.HandleFunc("GET /ui/audit", h.handleAuditPage)
	h.mux.HandleFunc("GET /ui/audit/table", h.handleAuditTable)
	h.mux.HandleFunc("GET /ui/audit/{id}", h.handleAuditDetail)
	h.mux.HandleFunc("POST /ui/audit/{id}/replay", h.handleAuditReplay)

	// Queues & DLQ Inspector (inspect, replay, copy/move, delete across streams)
	h.mux.HandleFunc("GET /ui/dlq", h.handleDLQPage)
	h.mux.HandleFunc("GET /ui/dlq/{seq}", h.handleDLQDetail)
	h.mux.HandleFunc("POST /ui/dlq/{seq}/replay", h.handleDLQReplay)
	h.mux.HandleFunc("POST /ui/dlq/replay-batch", h.handleDLQReplayBatch)
	h.mux.HandleFunc("DELETE /ui/dlq/{seq}", h.handleDLQDelete)
	h.mux.HandleFunc("POST /ui/dlq/purge", h.handleDLQPurge)
	h.mux.HandleFunc("GET /ui/streams/table", h.handleStreamsTable)
	h.mux.HandleFunc("GET /ui/streams/{stream}/{seq}", h.handleStreamMessageDetail)
	h.mux.HandleFunc("POST /ui/streams/{stream}/{seq}/copy", h.handleStreamMessageCopy)
	h.mux.HandleFunc("POST /ui/streams/{stream}/{seq}/move", h.handleStreamMessageMove)
	h.mux.HandleFunc("DELETE /ui/streams/{stream}/{seq}", h.handleStreamMessageDelete)

	// Engines Fleet
	h.mux.HandleFunc("GET /ui/engines", h.handleEnginesPage)
	h.mux.HandleFunc("GET /ui/engines/list", h.handleEnginesPartial)

	// Config & Secrets
	h.mux.HandleFunc("GET /ui/config", h.handleConfigPage)
	h.mux.HandleFunc("POST /ui/config", h.handleConfigSet)
	h.mux.HandleFunc("DELETE /ui/config/{scope}/{key}", h.handleConfigDelete)

	return h
}

// ServeHTTP dispatches Console Web and static asset requests.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "SAMEORIGIN")
	w.Header().Set("Referrer-Policy", "same-origin")
	h.mux.ServeHTTP(w, r)
}

func cacheStaticMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=3600")
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) render(w http.ResponseWriter, r *http.Request, status int, c templ.Component) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if err := c.Render(r.Context(), w); err != nil {
		h.logger.Warn("templ render error", "path", r.URL.Path, "error", err)
	}
}

func (h *Handler) pageMeta(title, activeNav string) PageMeta {
	return PageMeta{
		Title:     title,
		ActiveNav: activeNav,
		Version:   h.version,
	}
}

func (h *Handler) handleLoginPage(w http.ResponseWriter, r *http.Request) {
	mgr := h.svc.Auth()
	if mgr == nil || !mgr.Enabled() {
		http.Redirect(w, r, "/ui/", http.StatusFound)
		return
	}
	h.render(w, r, http.StatusOK, LoginPage(h.version, "", mgr.OIDC() != nil))
}

func (h *Handler) handleLoginSubmit(w http.ResponseWriter, r *http.Request) {
	mgr := h.svc.Auth()
	if mgr == nil || !mgr.Enabled() {
		http.Redirect(w, r, "/ui/", http.StatusFound)
		return
	}
	if err := r.ParseForm(); err != nil {
		h.render(w, r, http.StatusBadRequest, LoginPage(h.version, "Formulaire invalide.", mgr.OIDC() != nil))
		return
	}
	token, csrf, _, err := mgr.AuthenticateLocal(r.Context(), r.FormValue("username"), r.FormValue("password"))
	if err != nil {
		h.render(w, r, http.StatusUnauthorized, LoginPage(h.version, "Identifiant ou mot de passe incorrect.", mgr.OIDC() != nil))
		return
	}
	mgr.SetSessionCookies(w, token, csrf)
	http.Redirect(w, r, "/ui/", http.StatusFound)
}

func (h *Handler) handleLogout(w http.ResponseWriter, r *http.Request) {
	auth.ClearSessionCookies(w)
	http.Redirect(w, r, "/ui/login", http.StatusFound)
}

// --- Dashboard ---

func (h *Handler) loadDashboardData(ctx context.Context) (DashboardData, error) {
	summary, err := h.svc.Status(ctx, h.version)
	if err != nil {
		return DashboardData{}, err
	}
	streams, err := h.svc.ListStreams(ctx)
	if err != nil {
		h.logger.Warn("listing streams failed", "error", err)
	}
	stats, err := h.svc.AuditStats(ctx)
	if err != nil {
		h.logger.Warn("loading audit stats failed", "error", err)
		stats = &controlplane.AuditStats{}
	}
	recent, err := h.svc.QueryAudit(ctx, store.AuditFilter{Limit: 12})
	if err != nil {
		h.logger.Warn("loading recent audit failed", "error", err)
		recent = &store.AuditPage{}
	}

	activeRoutes := 0
	runningBundles := 0
	failedBundles := 0
	for _, eng := range summary.Engines {
		for _, m := range eng.Mediations {
			switch m.State {
			case "RUNNING":
				runningBundles++
				activeRoutes += len(m.Routes)
			case "FAILED":
				failedBundles++
			}
		}
	}

	var dlqDepth uint64
	for _, st := range streams {
		if st.Name == broker.StreamDLQ {
			dlqDepth = st.Messages
		}
	}

	return DashboardData{
		Meta:           h.pageMeta("Tableau de bord", "dashboard"),
		Engines:        summary.Engines,
		Mediations:     summary.Mediations,
		Streams:        streams,
		AuditStats:     *stats,
		RecentAudit:    recent.Exchanges,
		ActiveRoutes:   activeRoutes,
		RunningBundles: runningBundles,
		FailedBundles:  failedBundles,
		DLQDepth:       dlqDepth,
		UpdatedAt:      time.Now().UTC(),
	}, nil
}

func (h *Handler) handleDashboard(w http.ResponseWriter, r *http.Request) {
	data, err := h.loadDashboardData(r.Context())
	if err != nil {
		http.Error(w, "failed to load dashboard: "+err.Error(), http.StatusInternalServerError)
		return
	}
	h.render(w, r, http.StatusOK, DashboardPage(data))
}

// --- Mediations ---

func (h *Handler) loadMediationItems(ctx context.Context) ([]MediationListItem, error) {
	meds, err := h.svc.ListMediations(ctx)
	if err != nil {
		return nil, err
	}
	engines, err := h.svc.ListEngines(ctx)
	if err != nil {
		h.logger.Warn("listing engines failed", "error", err)
	}

	items := make([]MediationListItem, 0, len(meds))
	for _, m := range meds {
		item := MediationListItem{Mediation: m}
		for _, eng := range engines {
			for _, ms := range eng.Mediations {
				if ms.Name != m.Name {
					continue
				}
				switch ms.State {
				case "RUNNING":
					item.RunningNodes++
					if len(item.Routes) == 0 && len(ms.Routes) > 0 {
						item.Routes = ms.Routes
					}
				case "FAILED":
					item.FailedNodes++
					if item.LastError == "" && ms.LastError != "" {
						item.LastError = ms.LastError
					}
				}
			}
		}
		items = append(items, item)
	}
	return items, nil
}

func (h *Handler) handleMediationsPage(w http.ResponseWriter, r *http.Request) {
	items, err := h.loadMediationItems(r.Context())
	if err != nil {
		http.Error(w, "failed to list mediations: "+err.Error(), http.StatusInternalServerError)
		return
	}
	h.render(w, r, http.StatusOK, MediationsPage(MediationsPageData{
		Meta:         h.pageMeta("Médiations & Bundles", "mediations"),
		Items:        items,
		DefaultYAML:  defaultManifestTemplate,
		DefaultRoute: defaultRouteTemplate,
	}))
}

func (h *Handler) handleMediationsTable(w http.ResponseWriter, r *http.Request) {
	items, err := h.loadMediationItems(r.Context())
	if err != nil {
		http.Error(w, "failed to list mediations: "+err.Error(), http.StatusInternalServerError)
		return
	}
	h.render(w, r, http.StatusOK, MediationsTableRefreshPartial(items))
}

func (h *Handler) loadMediationEngineStates(ctx context.Context, name string) []EngineMediationRow {
	engines, _ := h.svc.ListEngines(ctx)
	var engineRows []EngineMediationRow
	for _, eng := range engines {
		for _, ms := range eng.Mediations {
			if ms.Name == name {
				engineRows = append(engineRows, EngineMediationRow{
					EngineID: eng.EngineID,
					Group:    eng.Group,
					State:    ms,
				})
			}
		}
	}
	return engineRows
}

func (h *Handler) handleMediationEnginesPartial(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	engineRows := h.loadMediationEngineStates(r.Context(), name)
	h.render(w, r, http.StatusOK, MediationEngineStatesPartial(engineRows))
}

func (h *Handler) handleMediationDetail(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	detail, err := h.svc.GetMediationBundle(r.Context(), name, "")
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "failed to load mediation: "+err.Error(), http.StatusInternalServerError)
		return
	}
	versions, err := h.svc.ListMediationVersions(r.Context(), name)
	if err != nil {
		http.Error(w, "failed to load versions: "+err.Error(), http.StatusInternalServerError)
		return
	}
	engineRows := h.loadMediationEngineStates(r.Context(), name)

	graphs := make([]RenderedRouteGraph, 0, len(detail.AllRoutes))
	for i, rt := range detail.AllRoutes {
		graphs = append(graphs, RenderRouteGraph(name, i, rt))
	}

	var diffFrom, diffTo string
	var diffLines []DiffLine
	if len(versions) >= 2 {
		diffTo = versions[0].Version
		diffFrom = versions[1].Version
		diffLines, _ = h.computeBundleVersionDiff(r.Context(), name, diffFrom, diffTo)
	}

	h.render(w, r, http.StatusOK, MediationDetailPage(MediationDetailData{
		Meta:         h.pageMeta("Médiation "+name, "mediations"),
		Mediation:    detail.Mediation,
		Versions:     versions,
		ActiveDetail: detail,
		Graphs:       graphs,
		EngineStates: engineRows,
		ManifestYAML: string(detail.Bundle.ManifestYAML),
		RouteFiles:   detail.RouteFiles,
		ScriptFiles:  detail.ScriptFiles,
		DiffFrom:     diffFrom,
		DiffTo:       diffTo,
		DiffLines:    diffLines,
	}))
}

func (h *Handler) handleMediationNodeInspect(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	routeID := r.URL.Query().Get("route")
	nodeID := r.URL.Query().Get("node")

	detail, err := h.svc.GetMediationBundle(r.Context(), name, "")
	if err != nil {
		h.render(w, r, http.StatusNotFound, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Introuvable", Message: err.Error()}))
		return
	}

	for i, rt := range detail.AllRoutes {
		g := RenderRouteGraph(name, i, rt)
		if routeID != "" && g.RouteID != routeID {
			continue
		}
		if node, ok := g.Nodes[nodeID]; ok {
			h.render(w, r, http.StatusOK, NodeInspectorPartial(node))
			return
		}
	}
	h.render(w, r, http.StatusNotFound, ActionAlertPartial(ActionAlert{
		Kind:    "error",
		Title:   "Nœud introuvable",
		Message: fmt.Sprintf("Le nœud %q n'existe pas dans la route %q.", nodeID, routeID),
	}))
}

func (h *Handler) handleMediationDiff(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	fromVer := r.URL.Query().Get("from")
	toVer := r.URL.Query().Get("to")
	lines, err := h.computeBundleVersionDiff(r.Context(), name, fromVer, toVer)
	if err != nil {
		h.render(w, r, http.StatusBadRequest, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Erreur de diff", Message: err.Error()}))
		return
	}
	h.render(w, r, http.StatusOK, DiffViewerPartial(lines))
}

func (h *Handler) computeBundleVersionDiff(ctx context.Context, name, fromVer, toVer string) ([]DiffLine, error) {
	a, err := h.svc.GetMediationBundle(ctx, name, fromVer)
	if err != nil {
		return nil, err
	}
	b, err := h.svc.GetMediationBundle(ctx, name, toVer)
	if err != nil {
		return nil, err
	}
	return ComputeLineDiff(serializeBundleForDiff(a), serializeBundleForDiff(b)), nil
}

func serializeBundleForDiff(d *controlplane.MediationBundleDetail) string {
	var sb strings.Builder
	sb.WriteString("# === mediation.yaml ===\n")
	sb.WriteString(strings.TrimRight(string(d.Bundle.ManifestYAML), "\n"))
	sb.WriteString("\n")
	for _, rf := range d.RouteFiles {
		sb.WriteString("\n# === " + rf.File + " ===\n")
		sb.WriteString(strings.TrimRight(rf.YAML, "\n"))
		sb.WriteString("\n")
	}
	for _, sf := range d.ScriptFiles {
		sb.WriteString("\n// === " + sf.File + " ===\n")
		sb.WriteString(strings.TrimRight(sf.Source, "\n"))
		sb.WriteString("\n")
	}
	return sb.String()
}

func parseBundleFormFiles(r *http.Request) (map[string][]byte, error) {
	if err := r.ParseForm(); err != nil {
		return nil, err
	}
	manifest := r.FormValue("manifest_yaml")
	if strings.TrimSpace(manifest) == "" {
		return nil, errors.New("mediation.yaml ne peut pas être vide")
	}
	files := map[string][]byte{
		"mediation.yaml": []byte(manifest),
	}

	routeNames := r.Form["route_filename"]
	routeYAMLs := r.Form["route_yaml"]
	if len(routeYAMLs) == 0 {
		return nil, errors.New("au moins un fichier de route YAML est requis")
	}
	for i, content := range routeYAMLs {
		fname := "routes/main.yaml"
		if i < len(routeNames) && strings.TrimSpace(routeNames[i]) != "" {
			fname = strings.TrimSpace(routeNames[i])
		} else if i > 0 {
			fname = fmt.Sprintf("routes/route-%d.yaml", i+1)
		}
		if !strings.HasPrefix(fname, "routes/") {
			fname = "routes/" + strings.TrimLeft(fname, "/")
		}
		files[fname] = []byte(content)
	}

	scriptNames := r.Form["script_filename"]
	scriptSources := r.Form["script_source"]
	for i, src := range scriptSources {
		if strings.TrimSpace(src) == "" {
			continue
		}
		sname := fmt.Sprintf("scripts/script-%d.js", i+1)
		if i < len(scriptNames) && strings.TrimSpace(scriptNames[i]) != "" {
			sname = strings.TrimSpace(scriptNames[i])
		}
		if !strings.HasPrefix(sname, "scripts/") {
			sname = "scripts/" + strings.TrimLeft(sname, "/")
		}
		files[sname] = []byte(src)
	}
	return files, nil
}

func (h *Handler) handleValidateYAML(w http.ResponseWriter, r *http.Request) {
	files, err := parseBundleFormFiles(r)
	if err != nil {
		h.render(w, r, http.StatusOK, ValidationResultPartial(ValidationFeedback{Valid: false, Error: err.Error()}))
		return
	}
	parsed, routes, err := h.svc.ValidateBundleFiles(r.Context(), files)
	if err != nil {
		h.render(w, r, http.StatusOK, ValidationResultPartial(ValidationFeedback{Valid: false, Error: err.Error()}))
		return
	}
	h.render(w, r, http.StatusOK, ValidationResultPartial(ValidationFeedback{
		Valid:       true,
		Name:        parsed.Manifest.Metadata.Name,
		Version:     parsed.Manifest.Metadata.Version,
		TargetGroup: parsed.Manifest.Spec.TargetGroup,
		Routes:      routes,
	}))
}

func (h *Handler) handleDeployYAML(w http.ResponseWriter, r *http.Request) {
	files, err := parseBundleFormFiles(r)
	if err != nil {
		h.render(w, r, http.StatusOK, ValidationResultPartial(ValidationFeedback{Valid: false, Error: err.Error()}))
		return
	}
	res, err := h.svc.DeployBundleFiles(r.Context(), files, "web-console")
	if err != nil {
		writeHXToast(w, "error", "Déploiement rejeté")
		h.render(w, r, http.StatusOK, ValidationResultPartial(ValidationFeedback{Valid: false, Error: err.Error()}))
		return
	}
	writeHXToast(w, "ok", fmt.Sprintf("Médiation %s@%s déployée", res.Mediation.Name, res.Version.Version))
	w.Header().Set("HX-Redirect", "/ui/mediations/"+url.PathEscape(res.Mediation.Name))
	h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{
		Kind:      "ok",
		Title:     "Déploiement réussi",
		Message:   fmt.Sprintf("%s@%s déployée (%d route(s)).", res.Mediation.Name, res.Version.Version, len(res.Routes)),
		LinkHref:  "/ui/mediations/" + url.PathEscape(res.Mediation.Name),
		LinkLabel: "Ouvrir la médiation",
	}))
}

func (h *Handler) handleDeployZIP(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, bundle.MaxArchiveSize+(1<<20))
	if err := r.ParseMultipartForm(bundle.MaxArchiveSize); err != nil {
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Upload invalide", Message: err.Error()}))
		return
	}
	f, _, err := r.FormFile("archive")
	if err != nil {
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Fichier manquant", Message: err.Error()}))
		return
	}
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, bundle.MaxArchiveSize+1))
	if err != nil {
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Lecture impossible", Message: err.Error()}))
		return
	}
	res, err := h.svc.DeployArchive(r.Context(), data, "web-console")
	if err != nil {
		writeHXToast(w, "error", "Déploiement ZIP rejeté")
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Déploiement rejeté", Message: err.Error()}))
		return
	}
	writeHXToast(w, "ok", fmt.Sprintf("Archive %s@%s déployée", res.Mediation.Name, res.Version.Version))
	w.Header().Set("HX-Redirect", "/ui/mediations/"+url.PathEscape(res.Mediation.Name))
	h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{
		Kind:    "ok",
		Title:   "Archive déployée",
		Message: fmt.Sprintf("%s@%s active.", res.Mediation.Name, res.Version.Version),
	}))
}

func (h *Handler) handleMediationStart(w http.ResponseWriter, r *http.Request) {
	h.handleMediationStateChange(w, r, store.StatusDeployed)
}

func (h *Handler) handleMediationStop(w http.ResponseWriter, r *http.Request) {
	h.handleMediationStateChange(w, r, store.StatusStopped)
}

func (h *Handler) handleMediationStateChange(w http.ResponseWriter, r *http.Request, targetStatus string) {
	name := r.PathValue("name")
	if _, err := h.svc.SetMediationStatus(r.Context(), name, targetStatus); err != nil {
		writeHXToast(w, "error", err.Error())
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeHXToast(w, "ok", fmt.Sprintf("%s → %s", name, targetStatus))
	if r.URL.Query().Get("redirect") == "detail" {
		w.Header().Set("HX-Redirect", "/ui/mediations/"+url.PathEscape(name))
		w.WriteHeader(http.StatusOK)
		return
	}
	items, err := h.loadMediationItems(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	h.render(w, r, http.StatusOK, MediationsTableRefreshPartial(items))
}

func (h *Handler) handleMediationRollback(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	_ = r.ParseForm()
	version := strings.TrimSpace(r.FormValue("version"))
	if version == "" {
		writeHXToast(w, "error", "Version cible manquante")
		http.Error(w, "version required", http.StatusBadRequest)
		return
	}
	if _, err := h.svc.Rollback(r.Context(), name, version); err != nil {
		writeHXToast(w, "error", err.Error())
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeHXToast(w, "ok", fmt.Sprintf("Rollback %s → %s", name, version))
	w.Header().Set("HX-Redirect", "/ui/mediations/"+url.PathEscape(name))
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleMediationDelete(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := h.svc.DeleteMediation(r.Context(), name); err != nil {
		writeHXToast(w, "error", err.Error())
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeHXToast(w, "ok", "Médiation "+name+" supprimée")
	items, err := h.loadMediationItems(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	h.render(w, r, http.StatusOK, MediationsTableRefreshPartial(items))
}

// --- Audit Explorer & Replay ---

func parseAuditFilterFromRequest(r *http.Request) (store.AuditFilter, string, string) {
	q := r.URL.Query()
	f := store.AuditFilter{
		CorrelationID:    strings.TrimSpace(q.Get("correlation_id")),
		ParentExchangeID: strings.TrimSpace(q.Get("parent_exchange_id")),
		MediationName:    strings.TrimSpace(q.Get("mediation")),
		RouteID:          strings.TrimSpace(q.Get("route")),
		SourceApp:        strings.TrimSpace(q.Get("source_app")),
		MessageType:      strings.TrimSpace(q.Get("message_type")),
		Status:           strings.TrimSpace(q.Get("status")),
		HeaderKey:        strings.TrimSpace(q.Get("header_key")),
		HeaderValue:      strings.TrimSpace(q.Get("header_value")),
		Search:           strings.TrimSpace(q.Get("search")),
		Limit:            25,
	}
	if n, err := strconv.Atoi(q.Get("limit")); err == nil && n > 0 && n <= 200 {
		f.Limit = n
	}
	if n, err := strconv.Atoi(q.Get("offset")); err == nil && n >= 0 {
		f.Offset = n
	}
	fromRaw := strings.TrimSpace(q.Get("from"))
	if t, ok := parseHTMLDateTime(fromRaw); ok {
		f.From = t
	}
	toRaw := strings.TrimSpace(q.Get("to"))
	if t, ok := parseHTMLDateTime(toRaw); ok {
		f.To = t
	}
	return f, fromRaw, toRaw
}

func parseHTMLDateTime(raw string) (time.Time, bool) {
	if raw == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05", "2006-01-02T15:04"} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func (h *Handler) handleAuditPage(w http.ResponseWriter, r *http.Request) {
	filter, fromRaw, toRaw := parseAuditFilterFromRequest(r)
	page, err := h.svc.QueryAudit(r.Context(), filter)
	if err != nil {
		http.Error(w, "failed to query audit: "+err.Error(), http.StatusInternalServerError)
		return
	}
	meds, _ := h.svc.ListMediations(r.Context())
	h.render(w, r, http.StatusOK, AuditPage(AuditExplorerData{
		Meta:       h.pageMeta("Explorateur d'Audit & Replay", "audit"),
		Filter:     filter,
		FromRaw:    fromRaw,
		ToRaw:      toRaw,
		Page:       *page,
		Mediations: meds,
	}))
}

func (h *Handler) handleAuditTable(w http.ResponseWriter, r *http.Request) {
	filter, _, _ := parseAuditFilterFromRequest(r)
	page, err := h.svc.QueryAudit(r.Context(), filter)
	if err != nil {
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Erreur de recherche", Message: err.Error()}))
		return
	}
	h.render(w, r, http.StatusOK, AuditTablePartial(*page, filter))
}

func (h *Handler) handleAuditDetail(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ex, err := h.svc.GetAudit(r.Context(), id)
	if err != nil {
		h.render(w, r, http.StatusNotFound, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Échange introuvable", Message: err.Error()}))
		return
	}

	inBytes, err := h.svc.GetAuditPayload(r.Context(), id, "in")
	if err != nil {
		inBytes = ex.BodyInInline
	}
	outBytes, err := h.svc.GetAuditPayload(r.Context(), id, "out")
	if err != nil {
		outBytes = ex.BodyOutInline
	}

	inFmt, inKind := FormatPayloadForDisplay(inBytes)
	outFmt, outKind := FormatPayloadForDisplay(outBytes)
	diffLines := ComputeLineDiff(inFmt, outFmt)

	childrenPage, err := h.svc.QueryAudit(r.Context(), store.AuditFilter{ParentExchangeID: id, Limit: 20})
	var children []store.AuditExchange
	if err == nil && childrenPage != nil {
		children = childrenPage.Exchanges
	}

	h.render(w, r, http.StatusOK, AuditDetailPartial(AuditDetailData{
		Exchange:         *ex,
		BodyInRaw:        string(inBytes),
		BodyInFormatted:  inFmt,
		BodyInKind:       inKind,
		BodyOutFormatted: outFmt,
		BodyOutKind:      outKind,
		DiffLines:        diffLines,
		HasDiff:          HasDiffChanges(diffLines),
		InHeaders:        sortHeaders(ex.HeadersIn),
		OutHeaders:       sortHeaders(ex.HeadersOut),
		Children:         children,
	}))
}

func (h *Handler) handleAuditReplay(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := r.ParseForm(); err != nil {
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Requête invalide", Message: err.Error()}))
		return
	}

	req := replay.AuditReplayRequest{
		ExchangeID:      id,
		ReplayedBy:      "web-console",
		Reason:          strings.TrimSpace(r.FormValue("reason")),
		OverrideHeaders: parseKeyValueLines(r.FormValue("override_headers")),
	}
	if r.FormValue("use_override_body") == "1" {
		req.HasOverrideBody = true
		req.OverrideBody = []byte(r.FormValue("override_body"))
	}

	res, err := h.svc.ReplayAudit(r.Context(), req)
	if err != nil {
		writeHXToast(w, "error", "Échec du rejeu")
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Échec du rejeu", Message: err.Error()}))
		return
	}

	if res.Status == "OK" {
		writeHXToast(w, "ok", fmt.Sprintf("Rejeu réussi (%s)", shortID(res.ExchangeID)))
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{
			Kind:      "ok",
			Title:     fmt.Sprintf("Rejeu réussi sur %s (%d ms)", res.EngineID, res.DurationMs),
			Message:   fmt.Sprintf("Nouvel échange : %s (corr=%s)", res.ExchangeID, res.CorrelationID),
			DrawerURL: "/ui/audit/" + url.PathEscape(res.ExchangeID),
			LinkLabel: "Voir le nouvel échange",
		}))
		return
	}

	writeHXToast(w, "error", "Rejeu exécuté en erreur")
	h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{
		Kind:      "error",
		Title:     fmt.Sprintf("Rejeu en erreur (%s)", res.Status),
		Message:   res.Error,
		DrawerURL: "/ui/audit/" + url.PathEscape(res.ExchangeID),
		LinkLabel: "Voir l'échange",
	}))
}

// --- Queues & DLQ ---

func (h *Handler) handleDLQPage(w http.ResponseWriter, r *http.Request) {
	selectedStream := strings.TrimSpace(r.URL.Query().Get("stream"))
	if selectedStream == "" {
		selectedStream = broker.StreamDLQ
	}
	subjectFilter := strings.TrimSpace(r.URL.Query().Get("subject"))

	streams, err := h.svc.ListStreams(r.Context())
	if err != nil {
		http.Error(w, "failed to list streams: "+err.Error(), http.StatusInternalServerError)
		return
	}

	var msgs []broker.DLQMessage
	if selectedStream == broker.StreamDLQ {
		msgs, err = h.svc.ListDLQ(r.Context(), subjectFilter, 100)
	} else {
		msgs, err = h.svc.ListStreamMessages(r.Context(), selectedStream, subjectFilter, 50)
	}
	if err != nil {
		h.logger.Warn("listing stream messages failed", "stream", selectedStream, "error", err)
		msgs = []broker.DLQMessage{}
	}

	var dlqTotal uint64
	for _, st := range streams {
		if st.Name == broker.StreamDLQ {
			dlqTotal = st.Messages
		}
	}
	meds, _ := h.svc.ListMediations(r.Context())

	h.render(w, r, http.StatusOK, DLQPage(DLQExplorerData{
		Meta:           h.pageMeta("Queues & DLQ (JetStream)", "dlq"),
		Streams:        streams,
		SelectedStream: selectedStream,
		SubjectFilter:  subjectFilter,
		Messages:       msgs,
		DLQTotal:       dlqTotal,
		Mediations:     meds,
	}))
}

func (h *Handler) handleDLQDetail(w http.ResponseWriter, r *http.Request) {
	h.renderStreamMessageDetail(w, r, broker.StreamDLQ)
}

func (h *Handler) handleStreamMessageDetail(w http.ResponseWriter, r *http.Request) {
	streamName := strings.TrimSpace(r.PathValue("stream"))
	if streamName == "" {
		streamName = broker.StreamDLQ
	}
	h.renderStreamMessageDetail(w, r, streamName)
}

func (h *Handler) renderStreamMessageDetail(w http.ResponseWriter, r *http.Request, streamName string) {
	seq, err := strconv.ParseUint(r.PathValue("seq"), 10, 64)
	if err != nil || seq == 0 {
		h.render(w, r, http.StatusBadRequest, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Séquence invalide", Message: "Numéro de séquence invalide."}))
		return
	}
	msg, err := h.svc.GetStreamMessage(r.Context(), streamName, seq)
	if err != nil {
		h.render(w, r, http.StatusNotFound, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Message introuvable", Message: err.Error()}))
		return
	}
	fmtBody, kind := FormatPayloadForDisplay(msg.Body)

	defaultTarget := msg.Headers["X-DLQ-Original-Subject"]
	if defaultTarget == "" {
		if streamName == broker.StreamDLQ && msg.MediationName != "" {
			defaultTarget = "siroq.msg." + msg.MediationName + ".in"
		} else {
			defaultTarget = msg.Subject
		}
	}

	suggestions := h.buildTransferTargetSuggestions(r.Context(), msg, defaultTarget)
	h.render(w, r, http.StatusOK, DLQDetailPartial(DLQDetailData{
		StreamName:       streamName,
		SubjectFilter:    strings.TrimSpace(r.URL.Query().Get("subject")),
		Message:          *msg,
		BodyRaw:          string(msg.Body),
		BodyFormatted:    fmtBody,
		BodyKind:         kind,
		Headers:          sortHeaders(msg.Headers),
		DefaultTarget:    defaultTarget,
		SuggestedTargets: suggestions,
	}))
}

func (h *Handler) buildTransferTargetSuggestions(ctx context.Context, msg *broker.DLQMessage, defaultTarget string) []string {
	seen := map[string]struct{}{}
	var out []string
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		if _, ok := seen[s]; ok {
			return
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}

	add(defaultTarget)
	if msg != nil {
		add(msg.Headers["X-DLQ-Original-Subject"])
		if msg.MediationName != "" {
			add("siroq.msg." + msg.MediationName + ".in")
			add("siroq.msg." + msg.MediationName + ".retry")
			add("siroq.dlq." + msg.MediationName + ".manual")
		}
		add(msg.Subject)
	}
	if meds, err := h.svc.ListMediations(ctx); err == nil {
		for _, m := range meds {
			add("siroq.msg." + m.Name + ".in")
			add("siroq.dlq." + m.Name + ".manual")
		}
	}
	return out
}

func (h *Handler) renderStreamsTableRefresh(w http.ResponseWriter, r *http.Request, streamName, subject string, alert *ActionAlert) {
	streams, _ := h.svc.ListStreams(r.Context())
	var msgs []broker.DLQMessage
	if streamName == broker.StreamDLQ {
		msgs, _ = h.svc.ListDLQ(r.Context(), subject, 100)
	} else {
		msgs, _ = h.svc.ListStreamMessages(r.Context(), streamName, subject, 50)
	}
	h.render(w, r, http.StatusOK, DLQStreamsRefreshPartial(streams, streamName, subject, msgs, alert))
}

func (h *Handler) handleStreamsTable(w http.ResponseWriter, r *http.Request) {
	streamName := strings.TrimSpace(r.URL.Query().Get("stream"))
	if streamName == "" {
		streamName = broker.StreamDLQ
	}
	subject := strings.TrimSpace(r.URL.Query().Get("subject"))
	h.renderStreamsTableRefresh(w, r, streamName, subject, nil)
}

func (h *Handler) handleStreamMessageCopy(w http.ResponseWriter, r *http.Request) {
	h.handleStreamMessageTransfer(w, r, false)
}

func (h *Handler) handleStreamMessageMove(w http.ResponseWriter, r *http.Request) {
	h.handleStreamMessageTransfer(w, r, true)
}

func (h *Handler) handleStreamMessageTransfer(w http.ResponseWriter, r *http.Request, move bool) {
	streamName := strings.TrimSpace(r.PathValue("stream"))
	seq, err := strconv.ParseUint(r.PathValue("seq"), 10, 64)
	if err != nil || seq == 0 {
		h.render(w, r, http.StatusBadRequest, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Séquence invalide", Message: "Séquence invalide."}))
		return
	}
	if err := r.ParseForm(); err != nil {
		h.render(w, r, http.StatusBadRequest, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Formulaire invalide", Message: err.Error()}))
		return
	}
	targetSubject := strings.TrimSpace(r.FormValue("target_subject"))
	actor := "web-console"
	if claims := auth.ClaimsFromContext(r.Context()); claims != nil && claims.Username != "" {
		actor = claims.Username
	}
	req := broker.TransferMessageRequest{
		SourceStream:  streamName,
		Sequence:      seq,
		TargetSubject: targetSubject,
		Move:          move,
		Actor:         actor,
		Reason:        strings.TrimSpace(r.FormValue("reason")),
	}
	if r.FormValue("use_override_body") == "1" {
		req.HasOverrideBody = true
		req.OverrideBody = []byte(r.FormValue("override_body"))
	}

	res, err := h.svc.TransferStreamMessage(r.Context(), req)
	if err != nil {
		writeHXToast(w, "error", "Échec du transfert")
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{
			Kind:    "error",
			Title:   "Échec du transfert",
			Message: err.Error(),
		}))
		return
	}

	verb := "Copié"
	if move {
		verb = "Déplacé"
	}
	w.Header().Set("HX-Trigger", fmt.Sprintf(`{"siroqToast":{"message":%q,"kind":"ok"},"siroqRefreshQueues":true}`,
		fmt.Sprintf("%s vers %s #%d", verb, res.TargetStream, res.TargetSeq)))
	h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{
		Kind:      "ok",
		Title:     fmt.Sprintf("%s avec succès (%s #%d → %s #%d)", verb, res.SourceStream, res.SourceSeq, res.TargetStream, res.TargetSeq),
		Message:   fmt.Sprintf("Sujet cible : %s", res.TargetSubject),
		LinkHref:  "/ui/dlq?stream=" + url.QueryEscape(res.TargetStream),
		LinkLabel: "Voir " + res.TargetStream,
	}))
}

func (h *Handler) handleStreamMessageDelete(w http.ResponseWriter, r *http.Request) {
	streamName := strings.TrimSpace(r.PathValue("stream"))
	seq, err := strconv.ParseUint(r.PathValue("seq"), 10, 64)
	if err != nil || seq == 0 {
		h.render(w, r, http.StatusBadRequest, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Séquence invalide", Message: "Séquence invalide."}))
		return
	}
	subject := strings.TrimSpace(r.URL.Query().Get("subject"))

	var alert ActionAlert
	if err := h.svc.DeleteStreamMessage(r.Context(), streamName, seq); err != nil {
		writeHXToast(w, "error", "Suppression échouée")
		alert = ActionAlert{Kind: "error", Title: "Erreur", Message: err.Error()}
	} else {
		writeHXToast(w, "ok", fmt.Sprintf("Message %s #%d supprimé", streamName, seq))
		alert = ActionAlert{Kind: "ok", Title: "Supprimé", Message: fmt.Sprintf("Message %s #%d supprimé.", streamName, seq)}
	}
	h.renderStreamsTableRefresh(w, r, streamName, subject, &alert)
}

func (h *Handler) handleDLQReplay(w http.ResponseWriter, r *http.Request) {
	seq, err := strconv.ParseUint(r.PathValue("seq"), 10, 64)
	if err != nil || seq == 0 {
		h.render(w, r, http.StatusBadRequest, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Séquence invalide", Message: "Séquence invalide."}))
		return
	}
	_ = r.ParseForm()

	delOnSuccess := true
	if r.FormValue("use_override_body") == "1" {
		delOnSuccess = r.FormValue("delete_on_success") == "1"
	}

	req := replay.DLQReplayRequest{
		Sequence:        seq,
		ReplayedBy:      "web-console",
		Reason:          strings.TrimSpace(r.FormValue("reason")),
		DeleteOnSuccess: &delOnSuccess,
	}
	if r.FormValue("use_override_body") == "1" {
		req.HasOverrideBody = true
		req.OverrideBody = []byte(r.FormValue("override_body"))
	}

	res, err := h.svc.ReplayDLQ(r.Context(), req)
	var alert ActionAlert
	if err != nil {
		writeHXToast(w, "error", "Échec du rejeu DLQ")
		alert = ActionAlert{Kind: "error", Title: fmt.Sprintf("Échec du rejeu DLQ #%d", seq), Message: err.Error()}
	} else if res.Status == "OK" {
		writeHXToast(w, "ok", fmt.Sprintf("DLQ #%d rejoué avec succès", seq))
		alert = ActionAlert{
			Kind:      "ok",
			Title:     fmt.Sprintf("Message DLQ #%d rejoué (%d ms)", seq, res.DurationMs),
			Message:   fmt.Sprintf("Nouvel échange : %s", res.ExchangeID),
			DrawerURL: "/ui/audit/" + url.PathEscape(res.ExchangeID),
			LinkLabel: "Voir l'échange",
		}
	} else {
		writeHXToast(w, "error", "Rejeu DLQ en erreur")
		alert = ActionAlert{Kind: "error", Title: fmt.Sprintf("Rejeu DLQ #%d en erreur", seq), Message: res.Error}
	}

	if r.URL.Query().Get("refresh") == "table" {
		subject := r.URL.Query().Get("subject")
		h.renderStreamsTableRefresh(w, r, broker.StreamDLQ, subject, &alert)
		return
	}
	h.render(w, r, http.StatusOK, ActionAlertPartial(alert))
}

func (h *Handler) handleDLQReplayBatch(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	subject := strings.TrimSpace(r.FormValue("subject"))

	res, err := h.svc.ReplayDLQBatch(r.Context(), replay.DLQBatchReplayRequest{
		Subject:    subject,
		Limit:      100,
		ReplayedBy: "web-console",
		Reason:     "Rejeu en masse depuis la console Web",
	})
	var alert ActionAlert
	if err != nil {
		writeHXToast(w, "error", "Échec du rejeu en masse")
		alert = ActionAlert{Kind: "error", Title: "Échec du rejeu en masse", Message: err.Error()}
	} else {
		writeHXToast(w, "ok", fmt.Sprintf("Batch replay : %d OK, %d échecs", res.Succeeded, res.Failed))
		kind := "ok"
		if res.Failed > 0 && res.Succeeded == 0 {
			kind = "error"
		}
		alert = ActionAlert{
			Kind:    kind,
			Title:   "Rejeu en masse terminé",
			Message: fmt.Sprintf("%d traités : %d réussis, %d en échec.", res.Attempted, res.Succeeded, res.Failed),
		}
	}
	h.renderStreamsTableRefresh(w, r, broker.StreamDLQ, subject, &alert)
}

func (h *Handler) handleDLQDelete(w http.ResponseWriter, r *http.Request) {
	seq, err := strconv.ParseUint(r.PathValue("seq"), 10, 64)
	if err != nil || seq == 0 {
		http.Error(w, "invalid sequence", http.StatusBadRequest)
		return
	}
	subject := r.URL.Query().Get("subject")
	var alert ActionAlert
	if err := h.svc.DeleteDLQ(r.Context(), seq); err != nil {
		writeHXToast(w, "error", err.Error())
		alert = ActionAlert{Kind: "error", Title: "Suppression échouée", Message: err.Error()}
	} else {
		writeHXToast(w, "ok", fmt.Sprintf("Message DLQ #%d supprimé", seq))
		alert = ActionAlert{Kind: "ok", Title: "Supprimé", Message: fmt.Sprintf("Message DLQ #%d supprimé.", seq)}
	}
	h.renderStreamsTableRefresh(w, r, broker.StreamDLQ, subject, &alert)
}

func (h *Handler) handleDLQPurge(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	subject := strings.TrimSpace(r.FormValue("subject"))
	var alert ActionAlert
	if err := h.svc.PurgeDLQ(r.Context(), subject); err != nil {
		writeHXToast(w, "error", err.Error())
		alert = ActionAlert{Kind: "error", Title: "Purge échouée", Message: err.Error()}
	} else {
		writeHXToast(w, "ok", "DLQ purgée")
		alert = ActionAlert{Kind: "ok", Title: "DLQ purgée", Message: "Tous les messages correspondants ont été supprimés."}
	}
	h.renderStreamsTableRefresh(w, r, broker.StreamDLQ, subject, &alert)
}

// --- Engines Fleet ---

func (h *Handler) handleEnginesPage(w http.ResponseWriter, r *http.Request) {
	engines, err := h.svc.ListEngines(r.Context())
	if err != nil {
		http.Error(w, "failed to list engines: "+err.Error(), http.StatusInternalServerError)
		return
	}
	sort.Slice(engines, func(i, j int) bool { return engines[i].EngineID < engines[j].EngineID })
	totalMeds, totalRoutes := 0, 0
	for _, e := range engines {
		totalMeds += len(e.Mediations)
		for _, m := range e.Mediations {
			totalRoutes += len(m.Routes)
		}
	}
	h.render(w, r, http.StatusOK, EnginesPage(EnginesFleetData{
		Meta:            h.pageMeta("Flotte d'Engines", "engines"),
		Engines:         engines,
		TotalMediations: totalMeds,
		TotalRoutes:     totalRoutes,
	}))
}

func (h *Handler) handleEnginesPartial(w http.ResponseWriter, r *http.Request) {
	engines, err := h.svc.ListEngines(r.Context())
	if err != nil {
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Erreur", Message: err.Error()}))
		return
	}
	sort.Slice(engines, func(i, j int) bool { return engines[i].EngineID < engines[j].EngineID })
	h.render(w, r, http.StatusOK, EnginesFleetPartial(engines))
}

// --- Config & Secrets ---

func (h *Handler) handleConfigPage(w http.ResponseWriter, r *http.Request) {
	scope := strings.TrimSpace(r.URL.Query().Get("scope"))
	entries, err := h.svc.ListConfig(r.Context(), scope)
	if err != nil {
		http.Error(w, "failed to list config: "+err.Error(), http.StatusInternalServerError)
		return
	}
	meds, _ := h.svc.ListMediations(r.Context())
	h.render(w, r, http.StatusOK, ConfigPage(ConfigPageData{
		Meta:        h.pageMeta("Configuration & Secrets", "config"),
		Entries:     entries,
		ScopeFilter: scope,
		Mediations:  meds,
	}))
}

func (h *Handler) handleConfigSet(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		h.render(w, r, http.StatusOK, ActionAlertPartial(ActionAlert{Kind: "error", Title: "Formulaire invalide", Message: err.Error()}))
		return
	}
	scope := strings.TrimSpace(r.FormValue("scope"))
	key := strings.TrimSpace(r.FormValue("key"))
	val := r.FormValue("value")
	isSecret := r.FormValue("is_secret") == "1" || r.FormValue("is_secret") == "true"
	desc := strings.TrimSpace(r.FormValue("description"))

	var alert ActionAlert
	if _, err := h.svc.SetConfig(r.Context(), scope, key, val, isSecret, desc, "web-console"); err != nil {
		writeHXToast(w, "error", err.Error())
		alert = ActionAlert{Kind: "error", Title: "Enregistrement échoué", Message: err.Error()}
	} else {
		writeHXToast(w, "ok", fmt.Sprintf("Variable %s/%s enregistrée", nonEmpty(scope, "global"), key))
		alert = ActionAlert{
			Kind:    "ok",
			Title:   "Synchronisé",
			Message: fmt.Sprintf("%s/%s enregistré et diffusé dans NATS KV.", nonEmpty(scope, "global"), key),
		}
	}
	entries, _ := h.svc.ListConfig(r.Context(), "")
	h.render(w, r, http.StatusOK, ConfigTablePartial(entries, "", &alert))
}

func (h *Handler) handleConfigDelete(w http.ResponseWriter, r *http.Request) {
	scope := r.PathValue("scope")
	key := r.PathValue("key")
	scopeFilter := r.URL.Query().Get("scope_filter")

	var alert ActionAlert
	if err := h.svc.DeleteConfig(r.Context(), scope, key); err != nil {
		writeHXToast(w, "error", err.Error())
		alert = ActionAlert{Kind: "error", Title: "Suppression échouée", Message: err.Error()}
	} else {
		writeHXToast(w, "ok", fmt.Sprintf("Variable %s/%s supprimée", scope, key))
		alert = ActionAlert{Kind: "ok", Title: "Supprimée", Message: fmt.Sprintf("Variable %s/%s supprimée.", scope, key)}
	}
	entries, _ := h.svc.ListConfig(r.Context(), scopeFilter)
	h.render(w, r, http.StatusOK, ConfigTablePartial(entries, scopeFilter, &alert))
}

func parseKeyValueLines(raw string) map[string]string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	out := make(map[string]string)
	for _, line := range strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		if k != "" {
			out[k] = strings.TrimSpace(v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
