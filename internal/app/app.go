package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tranchida/siroq/internal/alerting"
	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/auth"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/engine"
	"github.com/tranchida/siroq/internal/gateway"
	"github.com/tranchida/siroq/internal/observability"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/postgres"
	"github.com/tranchida/siroq/internal/store/sqlite"
	"github.com/tranchida/siroq/internal/ui"
)

// Version is the Siroq runtime version string.
const Version = "1.0.0-phase5"

// AuthConfig configures Control Plane authentication, bootstrap admin, API keys, and optional OIDC SSO.
type AuthConfig struct {
	Enabled       bool
	AdminUsername string
	AdminPassword string
	JWTSecret     string
	SecureCookies bool
	StaticAPIKeys []auth.AdminAPIKey
	OIDC          *auth.OIDCConfig
}

// AllInOneConfig configures a standalone single-binary Siroq instance.
type AllInOneConfig struct {
	HTTPAddr              string
	GRPCAddr              string
	DataDir               string
	DBDriver              string
	DBDSN                 string
	NATSHost              string
	NATSPort              int
	Group                 string
	EngineID              string
	MasterKey             string
	AllowExec             bool
	Disabled              []string
	AuditMode             audit.PublishMode
	RetentionDays         int
	GatewayAllowAnonymous *bool
	GatewayStaticKeys     []gateway.KeyPolicy
	GatewayTLSCert        string
	GatewayTLSKey         string
	GatewayTLSClientCA    string
	Auth                  AuthConfig
	AlertInterval         time.Duration
	LockTTL               time.Duration
	LeaseRenewInterval    time.Duration
	OTLPEndpoint          string
	Logger                *slog.Logger
}

// EngineConfig configures a standalone stateless GoCamel Engine node.
type EngineConfig struct {
	NATSURL            string
	Group              string
	EngineID           string
	MasterKey          string
	Policy             engine.ComponentPolicy
	AuditMode          audit.PublishMode
	MetricsAddr        string
	OTLPEndpoint       string
	LockTTL            time.Duration
	LeaseRenewInterval time.Duration
	Logger             *slog.Logger
}

// GatewayConfig configures a standalone Siroq SDK Gateway role.
type GatewayConfig struct {
	GRPCAddr        string
	HTTPAddr        string
	NATSURL         string
	AllowAnonymous  bool
	StaticKeys      []gateway.KeyPolicy
	TLSCertFile     string
	TLSKeyFile      string
	TLSClientCAFile string
	OTLPEndpoint    string
	Logger          *slog.Logger
}

// ControlPlaneConfig configures a standalone Control Plane node connected to external NATS.
type ControlPlaneConfig struct {
	HTTPAddr      string
	NATSURL       string
	DBDriver      string
	DBDSN         string
	DBPath        string // deprecated SQLite alias kept for compatibility
	DataDir       string
	MasterKey     string
	AllowExec     bool
	Disabled      []string
	Auth          AuthConfig
	AlertInterval time.Duration
	LockTTL       time.Duration
	OTLPEndpoint  string
	Logger        *slog.Logger
}

// AuditorConfig configures a standalone Siroq Auditor consumer node.
type AuditorConfig struct {
	NATSURL       string
	DBDriver      string
	DBDSN         string
	ConsumerName  string
	BatchSize     int
	FlushInterval time.Duration
	PurgeInterval time.Duration
	RetentionDays int
	NakDelay      time.Duration
	MetricsAddr   string
	OTLPEndpoint  string
	Logger        *slog.Logger
}

// Runtime holds a running Siroq instance (used both by the CLI and end-to-end tests).
type Runtime struct {
	HTTPAddr string
	GRPCAddr string
	NATSURL  string

	broker         *broker.Broker
	store          store.Store
	auditor        *audit.Auditor
	engine         *engine.Engine
	gateway        *gateway.Server
	service        *controlplane.Service
	authMgr        *auth.Manager
	metrics        *observability.Metrics
	alerting       *alerting.Engine
	server         *http.Server
	cancelBg       context.CancelFunc
	tracerShutdown func(context.Context) error
	logger         *slog.Logger
}

// StartAllInOne boots embedded NATS JetStream, SQLite WAL (or PostgreSQL), the Control Plane API,
// the embedded Auditor consumer, and a local gocamel Engine in a single process.
func StartAllInOne(ctx context.Context, cfg AllInOneConfig) (*Runtime, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.DataDir == "" {
		cfg.DataDir = "data"
	}
	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = "127.0.0.1:8080"
	}
	if cfg.GRPCAddr == "" {
		if strings.HasSuffix(cfg.HTTPAddr, ":0") {
			cfg.GRPCAddr = "127.0.0.1:0"
		} else {
			cfg.GRPCAddr = "127.0.0.1:9443"
		}
	}
	if cfg.Group == "" {
		cfg.Group = "default"
	}

	if err := os.MkdirAll(cfg.DataDir, 0o750); err != nil {
		return nil, fmt.Errorf("creating data dir %s: %w", cfg.DataDir, err)
	}

	seal, err := loadOrCreateSeal(cfg.MasterKey, filepath.Join(cfg.DataDir, "master.key"), logger)
	if err != nil {
		return nil, err
	}

	tracerShutdown, err := initOptionalTracer(ctx, "siroq-all-in-one", cfg.OTLPEndpoint, logger)
	if err != nil {
		return nil, err
	}
	metrics := observability.NewMetrics()

	brk, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: filepath.Join(cfg.DataDir, "nats"),
		Host:     cfg.NATSHost,
		Port:     cfg.NATSPort,
		LockTTL:  cfg.LockTTL,
		Logger:   logger,
	})
	if err != nil {
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("starting embedded broker: %w", err)
	}

	driver := normalizeDBDriver(cfg.DBDriver)
	dsn := cfg.DBDSN
	if driver == "sqlite" && strings.TrimSpace(dsn) == "" {
		dsn = filepath.Join(cfg.DataDir, "siroq.db")
	}

	st, err := openStore(ctx, driver, dsn)
	if err != nil {
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("opening %s store: %w", driver, err)
	}

	authMgr, err := buildAuthManager(ctx, cfg.Auth, st)
	if err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("initializing auth manager: %w", err)
	}

	policy := engine.ComponentPolicy{
		AllowExec: cfg.AllowExec,
		Disabled:  cfg.Disabled,
	}

	cpSvc, err := controlplane.NewService(controlplane.Config{
		Store:  st,
		Broker: brk,
		Seal:   seal,
		Policy: policy,
		Auth:   authMgr,
		Logger: logger,
	})
	if err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}

	if err := cpSvc.SyncAllToBroker(ctx); err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("syncing persisted state to broker: %w", err)
	}

	aud, err := audit.NewAuditor(audit.AuditorConfig{
		Store:                st,
		Broker:               brk,
		DefaultRetentionDays: cfg.RetentionDays,
		Logger:               logger,
	})
	if err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("creating embedded auditor: %w", err)
	}
	if err := aud.Start(ctx); err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("starting embedded auditor: %w", err)
	}

	eng, err := engine.New(engine.Options{
		EngineID:           cfg.EngineID,
		Group:              cfg.Group,
		Version:            Version,
		WorkBaseDir:        filepath.Join(cfg.DataDir, "work"),
		Broker:             brk,
		Seal:               seal,
		Policy:             policy,
		AuditMode:          cfg.AuditMode,
		Metrics:            metrics,
		LeaseRenewInterval: cfg.LeaseRenewInterval,
		Logger:             logger,
	})
	if err != nil {
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}

	if err := eng.Start(ctx); err != nil {
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("starting local engine: %w", err)
	}

	allowAnon := true
	if cfg.GatewayAllowAnonymous != nil {
		allowAnon = *cfg.GatewayAllowAnonymous
	}
	gwAuth := gateway.NewAuthenticator(gateway.AuthOptions{
		AllowAnonymous: allowAnon,
		AllowMTLS:      cfg.GatewayTLSClientCA != "",
		StaticPolicies: cfg.GatewayStaticKeys,
	})
	gwSrv, err := gateway.NewServer(gateway.Config{
		Broker:          brk,
		GRPCAddr:        cfg.GRPCAddr,
		Authenticator:   gwAuth,
		TLSCertFile:     cfg.GatewayTLSCert,
		TLSKeyFile:      cfg.GatewayTLSKey,
		TLSClientCAFile: cfg.GatewayTLSClientCA,
		Metrics:         metrics,
		Logger:          logger,
	})
	if err != nil {
		eng.Stop()
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("creating gateway server: %w", err)
	}
	if err := gwSrv.Start(ctx); err != nil {
		eng.Stop()
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("starting gateway server: %w", err)
	}

	alertEng, err := alerting.NewEngine(alerting.EngineConfig{
		Store:    st,
		Broker:   brk,
		Interval: cfg.AlertInterval,
		Logger:   logger,
	})
	if err != nil {
		gwSrv.Stop()
		eng.Stop()
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("creating alerting engine: %w", err)
	}

	bgCtx, cancelBg := context.WithCancel(context.Background())
	alertEng.Start(bgCtx)
	startStreamMetricsLoop(bgCtx, brk, metrics)

	handler := buildRootHTTPHandler(cpSvc, brk, gwSrv, authMgr, metrics, Version, logger)
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		cancelBg()
		alertEng.Stop()
		gwSrv.Stop()
		eng.Stop()
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("listening on %s: %w", cfg.HTTPAddr, err)
	}

	srv := &http.Server{
		Handler:           handler,
		BaseContext:       func(net.Listener) context.Context { return bgCtx },
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server exited unexpectedly", "error", err)
		}
	}()

	rt := &Runtime{
		HTTPAddr:       ln.Addr().String(),
		GRPCAddr:       gwSrv.Addr(),
		NATSURL:        brk.ClientURL(),
		broker:         brk,
		store:          st,
		auditor:        aud,
		engine:         eng,
		gateway:        gwSrv,
		service:        cpSvc,
		authMgr:        authMgr,
		metrics:        metrics,
		alerting:       alertEng,
		server:         srv,
		cancelBg:       cancelBg,
		tracerShutdown: tracerShutdown,
		logger:         logger,
	}

	logger.Info("siroq all-in-one ready",
		"http", "http://"+rt.HTTPAddr,
		"grpc", rt.GRPCAddr,
		"nats", rt.NATSURL,
		"group", cfg.Group,
		"dbDriver", driver,
		"version", Version,
	)
	return rt, nil
}

// Engine returns the embedded engine instance (nil in control-plane-only mode).
func (r *Runtime) Engine() *engine.Engine { return r.engine }

// Gateway returns the embedded gRPC gateway server (nil when not running gateway role).
func (r *Runtime) Gateway() *gateway.Server { return r.gateway }

// Auth returns the Control Plane auth Manager (nil on non-control-plane roles).
func (r *Runtime) Auth() *auth.Manager { return r.authMgr }

// Metrics returns the Prometheus metrics registry for this runtime.
func (r *Runtime) Metrics() *observability.Metrics { return r.metrics }

// Alerting returns the native Alerting Engine (nil on non-control-plane roles).
func (r *Runtime) Alerting() *alerting.Engine { return r.alerting }

// Shutdown gracefully stops HTTP, Alerting, Gateway, Engine, Auditor, Store, Tracer, and Broker.
func (r *Runtime) Shutdown(ctx context.Context) error {
	var errs []error
	if r.cancelBg != nil {
		r.cancelBg()
	}
	if r.alerting != nil {
		r.alerting.Stop()
	}
	if r.server != nil {
		if err := r.server.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shutting down HTTP server: %w", err))
		}
	}
	if r.gateway != nil {
		r.gateway.Stop()
	}
	if r.engine != nil {
		r.engine.Stop()
	}
	if r.auditor != nil {
		if err := r.auditor.Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("stopping auditor: %w", err))
		}
	}
	if r.store != nil {
		if err := r.store.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing store: %w", err))
		}
	}
	if r.broker != nil {
		r.broker.Close()
	}
	if r.tracerShutdown != nil {
		if err := r.tracerShutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("shutting down tracer: %w", err))
		}
	}
	return errors.Join(errs...)
}

// StartControlPlane runs only the Control Plane connected to an external NATS server.
func StartControlPlane(ctx context.Context, cfg ControlPlaneConfig) (*Runtime, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = "127.0.0.1:8080"
	}

	driver := normalizeDBDriver(cfg.DBDriver)
	dsn := strings.TrimSpace(cfg.DBDSN)
	if dsn == "" && driver == "sqlite" {
		dsn = strings.TrimSpace(cfg.DBPath)
	}
	dataDir := strings.TrimSpace(cfg.DataDir)

	var keyFile string
	if driver == "postgres" {
		if dataDir == "" {
			dataDir = "data"
		}
		keyFile = filepath.Join(dataDir, "master.key")
	} else {
		if dsn == "" {
			if dataDir == "" {
				dataDir = "data"
			}
			dsn = filepath.Join(dataDir, "siroq.db")
		}
		if dataDir != "" {
			keyFile = filepath.Join(dataDir, "master.key")
		} else {
			keyFile = filepath.Join(filepath.Dir(dsn), "master.key")
		}
	}

	tracerShutdown, err := initOptionalTracer(ctx, "siroq-control-plane", cfg.OTLPEndpoint, logger)
	if err != nil {
		return nil, err
	}
	metrics := observability.NewMetrics()

	seal, err := loadOrCreateSeal(cfg.MasterKey, keyFile, logger)
	if err != nil {
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	brk, err := broker.Open(ctx, broker.Options{
		Embedded: false,
		URL:      cfg.NATSURL,
		LockTTL:  cfg.LockTTL,
		Logger:   logger,
	})
	if err != nil {
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	st, err := openStore(ctx, driver, dsn)
	if err != nil {
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	authMgr, err := buildAuthManager(ctx, cfg.Auth, st)
	if err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	svc, err := controlplane.NewService(controlplane.Config{
		Store:  st,
		Broker: brk,
		Seal:   seal,
		Policy: engine.ComponentPolicy{
			AllowExec: cfg.AllowExec,
			Disabled:  cfg.Disabled,
		},
		Auth:   authMgr,
		Logger: logger,
	})
	if err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	if err := svc.SyncAllToBroker(ctx); err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	alertEng, err := alerting.NewEngine(alerting.EngineConfig{
		Store:    st,
		Broker:   brk,
		Interval: cfg.AlertInterval,
		Logger:   logger,
	})
	if err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	bgCtx, cancelBg := context.WithCancel(context.Background())
	alertEng.Start(bgCtx)
	startStreamMetricsLoop(bgCtx, brk, metrics)

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		cancelBg()
		alertEng.Stop()
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	srv := &http.Server{
		Handler:           buildRootHTTPHandler(svc, brk, nil, authMgr, metrics, Version, logger),
		BaseContext:       func(net.Listener) context.Context { return bgCtx },
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server exited unexpectedly", "error", err)
		}
	}()
	return &Runtime{
		HTTPAddr:       ln.Addr().String(),
		NATSURL:        brk.ClientURL(),
		broker:         brk,
		store:          st,
		service:        svc,
		authMgr:        authMgr,
		metrics:        metrics,
		alerting:       alertEng,
		server:         srv,
		cancelBg:       cancelBg,
		tracerShutdown: tracerShutdown,
		logger:         logger,
	}, nil
}

// StartAuditor runs a standalone Auditor consumer connected to an external NATS server
// and a SQLite or PostgreSQL store.
func StartAuditor(ctx context.Context, cfg AuditorConfig) (*Runtime, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	tracerShutdown, err := initOptionalTracer(ctx, "siroq-auditor", cfg.OTLPEndpoint, logger)
	if err != nil {
		return nil, err
	}
	metrics := observability.NewMetrics()

	driver := normalizeDBDriver(cfg.DBDriver)
	dsn := strings.TrimSpace(cfg.DBDSN)
	if driver == "sqlite" && dsn == "" {
		dsn = filepath.Join("data", "siroq.db")
	}

	brk, err := broker.Open(ctx, broker.Options{
		Embedded: false,
		URL:      cfg.NATSURL,
		Logger:   logger,
	})
	if err != nil {
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}

	st, err := openStore(ctx, driver, dsn)
	if err != nil {
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, fmt.Errorf("opening %s store: %w", driver, err)
	}

	aud, err := audit.NewAuditor(audit.AuditorConfig{
		Store:                st,
		Broker:               brk,
		ConsumerName:         cfg.ConsumerName,
		BatchSize:            cfg.BatchSize,
		FlushInterval:        cfg.FlushInterval,
		PurgeInterval:        cfg.PurgeInterval,
		DefaultRetentionDays: cfg.RetentionDays,
		NakDelay:             cfg.NakDelay,
		Logger:               logger,
	})
	if err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	if err := aud.Start(ctx); err != nil {
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}

	httpSrv, httpAddr, err := startOptionalMetricsServer(cfg.MetricsAddr, metrics, logger)
	if err != nil {
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}

	logger.Info("siroq auditor ready", "nats", brk.ClientURL(), "dbDriver", driver, "metrics", httpAddr, "version", Version)
	return &Runtime{
		HTTPAddr:       httpAddr,
		NATSURL:        brk.ClientURL(),
		broker:         brk,
		store:          st,
		auditor:        aud,
		metrics:        metrics,
		server:         httpSrv,
		tracerShutdown: tracerShutdown,
		logger:         logger,
	}, nil
}

// StartEngine runs a standalone stateless gocamel Engine connected to an external NATS server.
func StartEngine(
	ctx context.Context,
	natsURL, group, engineID, masterKey string,
	policy engine.ComponentPolicy,
	logger *slog.Logger,
) (*Runtime, error) {
	return StartEngineWithConfig(ctx, EngineConfig{
		NATSURL:   natsURL,
		Group:     group,
		EngineID:  engineID,
		MasterKey: masterKey,
		Policy:    policy,
		Logger:    logger,
	})
}

// StartEngineWithConfig runs a standalone stateless gocamel Engine with full Phase 5 observability & HA options.
func StartEngineWithConfig(ctx context.Context, cfg EngineConfig) (*Runtime, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	tracerShutdown, err := initOptionalTracer(ctx, "siroq-engine", cfg.OTLPEndpoint, logger)
	if err != nil {
		return nil, err
	}
	metrics := observability.NewMetrics()

	var seal *crypto.Seal
	if cfg.MasterKey != "" {
		seal, err = crypto.NewSealFromString(cfg.MasterKey)
		if err != nil {
			shutdownTracerGracefully(tracerShutdown)
			return nil, err
		}
	}
	brk, err := broker.Open(ctx, broker.Options{
		Embedded: false,
		URL:      cfg.NATSURL,
		LockTTL:  cfg.LockTTL,
		Logger:   logger,
	})
	if err != nil {
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	eng, err := engine.New(engine.Options{
		EngineID:           cfg.EngineID,
		Group:              cfg.Group,
		Version:            Version,
		Broker:             brk,
		Seal:               seal,
		Policy:             cfg.Policy,
		AuditMode:          cfg.AuditMode,
		Metrics:            metrics,
		LeaseRenewInterval: cfg.LeaseRenewInterval,
		Logger:             logger,
	})
	if err != nil {
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	if err := eng.Start(ctx); err != nil {
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}

	httpSrv, httpAddr, err := startOptionalMetricsServer(cfg.MetricsAddr, metrics, logger)
	if err != nil {
		eng.Stop()
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}

	return &Runtime{
		HTTPAddr:       httpAddr,
		NATSURL:        brk.ClientURL(),
		broker:         brk,
		engine:         eng,
		metrics:        metrics,
		server:         httpSrv,
		tracerShutdown: tracerShutdown,
		logger:         logger,
	}, nil
}

func buildRootHTTPHandler(
	svc *controlplane.Service,
	brk *broker.Broker,
	gw *gateway.Server,
	authMgr *auth.Manager,
	metrics *observability.Metrics,
	version string,
	logger *slog.Logger,
) http.Handler {
	api := controlplane.NewHTTPHandler(svc, version, logger)
	console := ui.NewHandler(svc, brk, version, logger)

	root := http.NewServeMux()
	root.Handle("/api/", api)
	root.Handle("/auth/", api)
	root.Handle("/healthz", api)
	if metrics != nil {
		root.Handle("GET /metrics", metrics.Handler())
	}
	if gw != nil {
		root.Handle("/gateway/", gateway.NewHTTPHandler(gw))
	}
	root.Handle("/", console)
	return auth.Middleware(authMgr, root)
}

// StartGateway runs a standalone Siroq gRPC + HTTP fallback SDK Gateway connected to external NATS.
func StartGateway(ctx context.Context, cfg GatewayConfig) (*Runtime, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.GRPCAddr == "" {
		cfg.GRPCAddr = "127.0.0.1:9443"
	}

	tracerShutdown, err := initOptionalTracer(ctx, "siroq-gateway", cfg.OTLPEndpoint, logger)
	if err != nil {
		return nil, err
	}
	metrics := observability.NewMetrics()

	brk, err := broker.Open(ctx, broker.Options{
		Embedded: false,
		URL:      cfg.NATSURL,
		Logger:   logger,
	})
	if err != nil {
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}

	gwAuth := gateway.NewAuthenticator(gateway.AuthOptions{
		AllowAnonymous: cfg.AllowAnonymous,
		AllowMTLS:      cfg.TLSClientCAFile != "",
		StaticPolicies: cfg.StaticKeys,
	})
	gwSrv, err := gateway.NewServer(gateway.Config{
		Broker:          brk,
		GRPCAddr:        cfg.GRPCAddr,
		Authenticator:   gwAuth,
		TLSCertFile:     cfg.TLSCertFile,
		TLSKeyFile:      cfg.TLSKeyFile,
		TLSClientCAFile: cfg.TLSClientCAFile,
		Metrics:         metrics,
		Logger:          logger,
	})
	if err != nil {
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}
	if err := gwSrv.Start(ctx); err != nil {
		brk.Close()
		shutdownTracerGracefully(tracerShutdown)
		return nil, err
	}

	var (
		httpSrv  *http.Server
		httpAddr string
	)
	if cfg.HTTPAddr != "" {
		ln, err := net.Listen("tcp", cfg.HTTPAddr)
		if err != nil {
			gwSrv.Stop()
			brk.Close()
			shutdownTracerGracefully(tracerShutdown)
			return nil, fmt.Errorf("gateway HTTP listening on %s: %w", cfg.HTTPAddr, err)
		}
		httpAddr = ln.Addr().String()
		mux := http.NewServeMux()
		mux.Handle("/gateway/", gateway.NewHTTPHandler(gwSrv))
		mux.Handle("GET /metrics", metrics.Handler())
		mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		})
		httpSrv = &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		go func() {
			if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("gateway HTTP server exited unexpectedly", "error", err)
			}
		}()
	}

	logger.Info("siroq gateway ready", "grpc", gwSrv.Addr(), "http", httpAddr, "nats", brk.ClientURL(), "version", Version)
	return &Runtime{
		HTTPAddr:       httpAddr,
		GRPCAddr:       gwSrv.Addr(),
		NATSURL:        brk.ClientURL(),
		broker:         brk,
		gateway:        gwSrv,
		metrics:        metrics,
		server:         httpSrv,
		tracerShutdown: tracerShutdown,
		logger:         logger,
	}, nil
}

func buildAuthManager(ctx context.Context, cfg AuthConfig, st store.Store) (*auth.Manager, error) {
	mgr, err := auth.NewManager(auth.Config{
		Enabled:       cfg.Enabled,
		JWTSecret:     []byte(cfg.JWTSecret),
		SecureCookies: cfg.SecureCookies,
		Store:         st,
		StaticAPIKeys: cfg.StaticAPIKeys,
		OIDC:          cfg.OIDC,
	})
	if err != nil {
		return nil, err
	}
	if cfg.Enabled && strings.TrimSpace(cfg.AdminPassword) != "" {
		if err := mgr.EnsureBootstrapAdmin(ctx, cfg.AdminUsername, cfg.AdminPassword); err != nil {
			return nil, err
		}
	}
	return mgr, nil
}

func initOptionalTracer(ctx context.Context, serviceName, otlpEndpoint string, logger *slog.Logger) (func(context.Context) error, error) {
	if strings.TrimSpace(otlpEndpoint) == "" {
		return nil, nil
	}
	shutdown, err := observability.InitTracer(ctx, serviceName, Version, otlpEndpoint)
	if err != nil {
		return nil, fmt.Errorf("initializing OTLP tracer (%s): %w", otlpEndpoint, err)
	}
	logger.Info("OpenTelemetry OTLP tracer enabled", "service", serviceName, "endpoint", otlpEndpoint)
	return shutdown, nil
}

func shutdownTracerGracefully(fn func(context.Context) error) {
	if fn == nil {
		return
	}
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = fn(c)
}

func startStreamMetricsLoop(ctx context.Context, brk *broker.Broker, metrics *observability.Metrics) {
	if brk == nil || metrics == nil {
		return
	}
	update := func() {
		qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		streams, err := brk.ListStreams(qCtx)
		if err != nil {
			return
		}
		for _, s := range streams {
			switch s.Name {
			case broker.StreamDLQ:
				metrics.SetDLQMessages(float64(s.Messages))
			case broker.StreamAudit:
				metrics.SetAuditQueueDepth(float64(s.Messages))
			}
		}
	}
	update()
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				update()
			}
		}
	}()
}

func startOptionalMetricsServer(addr string, metrics *observability.Metrics, logger *slog.Logger) (*http.Server, string, error) {
	if strings.TrimSpace(addr) == "" {
		return nil, "", nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, "", fmt.Errorf("metrics server listening on %s: %w", addr, err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics HTTP server exited unexpectedly", "error", err)
		}
	}()
	return srv, ln.Addr().String(), nil
}

func normalizeDBDriver(dbDriver string) string {
	d := strings.ToLower(strings.TrimSpace(dbDriver))
	switch d {
	case "", "sqlite", "sqlite3":
		return "sqlite"
	case "postgres", "postgresql":
		return "postgres"
	default:
		return d
	}
}

func openStore(ctx context.Context, dbDriver, dbDSN string) (store.Store, error) {
	switch normalizeDBDriver(dbDriver) {
	case "sqlite":
		return sqlite.Open(ctx, dbDSN)
	case "postgres":
		return postgres.Open(ctx, dbDSN)
	default:
		return nil, fmt.Errorf("unsupported db driver %q (expected 'sqlite' or 'postgres')", dbDriver)
	}
}

func stopAuditorGracefully(aud *audit.Auditor) {
	if aud == nil {
		return
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	_ = aud.Stop(stopCtx)
}

func loadOrCreateSeal(explicitKey, keyFile string, logger *slog.Logger) (*crypto.Seal, error) {
	if explicitKey != "" {
		return crypto.NewSealFromString(explicitKey)
	}
	if envKey := strings.TrimSpace(os.Getenv("SIROQ_MASTER_KEY")); envKey != "" {
		return crypto.NewSealFromString(envKey)
	}

	if existing, err := os.ReadFile(keyFile); err == nil {
		trimmed := strings.TrimSpace(string(existing))
		if trimmed != "" {
			return crypto.NewSealFromString(trimmed)
		}
	}

	generated, err := crypto.GenerateKey()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(keyFile), 0o750); err != nil {
		return nil, fmt.Errorf("creating key dir: %w", err)
	}
	if err := os.WriteFile(keyFile, []byte(generated+"\n"), 0o600); err != nil {
		return nil, fmt.Errorf("persisting generated master key: %w", err)
	}
	logger.Warn("generated local master key for standalone mode; set SIROQ_MASTER_KEY in production", "path", keyFile)
	return crypto.NewSealFromString(generated)
}
