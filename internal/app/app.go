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

	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/engine"
	"github.com/tranchida/siroq/internal/gateway"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/postgres"
	"github.com/tranchida/siroq/internal/store/sqlite"
	"github.com/tranchida/siroq/internal/ui"
)

// Version is the Siroq runtime version string.
const Version = "0.4.0-phase4"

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
	Logger                *slog.Logger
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
	Logger          *slog.Logger
}

// ControlPlaneConfig configures a standalone Control Plane node connected to external NATS.
type ControlPlaneConfig struct {
	HTTPAddr  string
	NATSURL   string
	DBDriver  string
	DBDSN     string
	DBPath    string // deprecated SQLite alias kept for compatibility
	DataDir   string
	MasterKey string
	AllowExec bool
	Disabled  []string
	Logger    *slog.Logger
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
	Logger        *slog.Logger
}

// Runtime holds a running Siroq instance (used both by the CLI and end-to-end tests).
type Runtime struct {
	HTTPAddr string
	GRPCAddr string
	NATSURL  string

	broker  *broker.Broker
	store   store.Store
	auditor *audit.Auditor
	engine  *engine.Engine
	gateway *gateway.Server
	service *controlplane.Service
	server  *http.Server
	logger  *slog.Logger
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

	brk, err := broker.Open(ctx, broker.Options{
		Embedded: true,
		StoreDir: filepath.Join(cfg.DataDir, "nats"),
		Host:     cfg.NATSHost,
		Port:     cfg.NATSPort,
		Logger:   logger,
	})
	if err != nil {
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
		return nil, fmt.Errorf("opening %s store: %w", driver, err)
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
		Logger: logger,
	})
	if err != nil {
		_ = st.Close()
		brk.Close()
		return nil, err
	}

	if err := cpSvc.SyncAllToBroker(ctx); err != nil {
		_ = st.Close()
		brk.Close()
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
		return nil, fmt.Errorf("creating embedded auditor: %w", err)
	}
	if err := aud.Start(ctx); err != nil {
		_ = st.Close()
		brk.Close()
		return nil, fmt.Errorf("starting embedded auditor: %w", err)
	}

	eng, err := engine.New(engine.Options{
		EngineID:    cfg.EngineID,
		Group:       cfg.Group,
		Version:     Version,
		WorkBaseDir: filepath.Join(cfg.DataDir, "work"),
		Broker:      brk,
		Seal:        seal,
		Policy:      policy,
		AuditMode:   cfg.AuditMode,
		Logger:      logger,
	})
	if err != nil {
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		return nil, err
	}

	if err := eng.Start(ctx); err != nil {
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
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
		Logger:          logger,
	})
	if err != nil {
		eng.Stop()
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		return nil, fmt.Errorf("creating gateway server: %w", err)
	}
	if err := gwSrv.Start(ctx); err != nil {
		eng.Stop()
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		return nil, fmt.Errorf("starting gateway server: %w", err)
	}

	handler := buildRootHTTPHandler(cpSvc, brk, gwSrv, Version, logger)
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		gwSrv.Stop()
		eng.Stop()
		stopAuditorGracefully(aud)
		_ = st.Close()
		brk.Close()
		return nil, fmt.Errorf("listening on %s: %w", cfg.HTTPAddr, err)
	}

	srv := &http.Server{
		Handler:           handler,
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
		HTTPAddr: ln.Addr().String(),
		GRPCAddr: gwSrv.Addr(),
		NATSURL:  brk.ClientURL(),
		broker:   brk,
		store:    st,
		auditor:  aud,
		engine:   eng,
		gateway:  gwSrv,
		service:  cpSvc,
		server:   srv,
		logger:   logger,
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

// Shutdown gracefully stops HTTP, Gateway, Engine, Auditor, Store, and Broker.
func (r *Runtime) Shutdown(ctx context.Context) error {
	var errs []error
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

	seal, err := loadOrCreateSeal(cfg.MasterKey, keyFile, logger)
	if err != nil {
		return nil, err
	}
	brk, err := broker.Open(ctx, broker.Options{
		Embedded: false,
		URL:      cfg.NATSURL,
		Logger:   logger,
	})
	if err != nil {
		return nil, err
	}
	st, err := openStore(ctx, driver, dsn)
	if err != nil {
		brk.Close()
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
		Logger: logger,
	})
	if err != nil {
		_ = st.Close()
		brk.Close()
		return nil, err
	}
	if err := svc.SyncAllToBroker(ctx); err != nil {
		_ = st.Close()
		brk.Close()
		return nil, err
	}
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		_ = st.Close()
		brk.Close()
		return nil, err
	}
	srv := &http.Server{
		Handler:           buildRootHTTPHandler(svc, brk, nil, Version, logger),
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
		HTTPAddr: ln.Addr().String(),
		NATSURL:  brk.ClientURL(),
		broker:   brk,
		store:    st,
		service:  svc,
		server:   srv,
		logger:   logger,
	}, nil
}

// StartAuditor runs a standalone Auditor consumer connected to an external NATS server
// and a SQLite or PostgreSQL store.
func StartAuditor(ctx context.Context, cfg AuditorConfig) (*Runtime, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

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
		return nil, err
	}

	st, err := openStore(ctx, driver, dsn)
	if err != nil {
		brk.Close()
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
		return nil, err
	}
	if err := aud.Start(ctx); err != nil {
		_ = st.Close()
		brk.Close()
		return nil, err
	}

	logger.Info("siroq auditor ready", "nats", brk.ClientURL(), "dbDriver", driver, "version", Version)
	return &Runtime{
		NATSURL: brk.ClientURL(),
		broker:  brk,
		store:   st,
		auditor: aud,
		logger:  logger,
	}, nil
}

// StartEngine runs a standalone stateless gocamel Engine connected to an external NATS server.
func StartEngine(
	ctx context.Context,
	natsURL, group, engineID, masterKey string,
	policy engine.ComponentPolicy,
	logger *slog.Logger,
) (*Runtime, error) {
	if logger == nil {
		logger = slog.Default()
	}
	var seal *crypto.Seal
	if masterKey != "" {
		var err error
		seal, err = crypto.NewSealFromString(masterKey)
		if err != nil {
			return nil, err
		}
	}
	brk, err := broker.Open(ctx, broker.Options{
		Embedded: false,
		URL:      natsURL,
		Logger:   logger,
	})
	if err != nil {
		return nil, err
	}
	eng, err := engine.New(engine.Options{
		EngineID: engineID,
		Group:    group,
		Version:  Version,
		Broker:   brk,
		Seal:     seal,
		Policy:   policy,
		Logger:   logger,
	})
	if err != nil {
		brk.Close()
		return nil, err
	}
	if err := eng.Start(ctx); err != nil {
		brk.Close()
		return nil, err
	}
	return &Runtime{
		NATSURL: brk.ClientURL(),
		broker:  brk,
		engine:  eng,
		logger:  logger,
	}, nil
}

func buildRootHTTPHandler(
	svc *controlplane.Service,
	brk *broker.Broker,
	gw *gateway.Server,
	version string,
	logger *slog.Logger,
) http.Handler {
	api := controlplane.NewHTTPHandler(svc, version, logger)
	console := ui.NewHandler(svc, brk, version, logger)

	root := http.NewServeMux()
	root.Handle("/api/", api)
	root.Handle("/healthz", api)
	if gw != nil {
		root.Handle("/gateway/", gateway.NewHTTPHandler(gw))
	}
	root.Handle("/", console)
	return root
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

	brk, err := broker.Open(ctx, broker.Options{
		Embedded: false,
		URL:      cfg.NATSURL,
		Logger:   logger,
	})
	if err != nil {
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
		Logger:          logger,
	})
	if err != nil {
		brk.Close()
		return nil, err
	}
	if err := gwSrv.Start(ctx); err != nil {
		brk.Close()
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
			return nil, fmt.Errorf("gateway HTTP listening on %s: %w", cfg.HTTPAddr, err)
		}
		httpAddr = ln.Addr().String()
		mux := http.NewServeMux()
		mux.Handle("/gateway/", gateway.NewHTTPHandler(gwSrv))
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
		HTTPAddr: httpAddr,
		GRPCAddr: gwSrv.Addr(),
		NATSURL:  brk.ClientURL(),
		broker:   brk,
		gateway:  gwSrv,
		server:   httpSrv,
		logger:   logger,
	}, nil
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
