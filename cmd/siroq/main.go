package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/tranchida/siroq/internal/app"
	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/auth"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/ctl"
	"github.com/tranchida/siroq/internal/engine"
	"github.com/tranchida/siroq/internal/replay"
	"github.com/tranchida/siroq/internal/scaffold"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/testrunner"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "siroq: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		printUsage()
		return nil
	}

	switch args[0] {
	case "start", "all-in-one":
		return runStart(args[1:])
	case "control-plane":
		return runControlPlane(args[1:])
	case "engine":
		return runEngine(args[1:])
	case "auditor":
		return runAuditor(args[1:])
	case "gateway":
		return runGateway(args[1:])
	case "ctl":
		return runCtl(args[1:])
	case "init":
		return runInit(args[1:])
	case "skill":
		return runSkill(args[1:])
	case "test":
		return runTest(args[1:])
	case "version", "--version", "-v":
		fmt.Printf("siroq %s\n", app.Version)
		return nil
	case "help", "--help", "-h":
		printUsage()
		return nil
	default:
		printUsage()
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func runStart(args []string) error {
	fs := flag.NewFlagSet("start", flag.ContinueOnError)
	httpAddr := fs.String("http-addr", "127.0.0.1:8080", "HTTP listen address")
	grpcAddr := fs.String("grpc-addr", "127.0.0.1:9443", "gRPC SDK gateway listen address")
	allowAnon := fs.Bool("gateway-allow-anonymous", true, "Allow unauthenticated SDK calls on the local gateway (disable in production)")
	dataDir := fs.String("data-dir", "data", "Local data directory (SQLite, JetStream, master key)")
	dbDriver := fs.String("db-driver", "sqlite", "Database driver (sqlite or postgres)")
	dsn := fs.String("dsn", "", "Database DSN (defaults to <data-dir>/siroq.db for sqlite)")
	natsHost := fs.String("nats-host", "127.0.0.1", "Embedded NATS bind host")
	natsPort := fs.Int("nats-port", 4222, "Embedded NATS TCP port")
	group := fs.String("group", "default", "Local engine target group")
	engineID := fs.String("engine-id", "", "Optional engine identifier")
	allowExec := fs.Bool("allow-exec", false, "Enable gocamel exec: component (disabled by default)")
	disabled := fs.String("disable-components", "", "Comma-separated list of component schemes to disable")
	auditMode := fs.String("audit-mode", string(audit.ModeBestEffort), "Audit publish mode (best-effort or strict-ack)")
	retentionDays := fs.Int("retention-days", 30, "Default audit retention in days")
	authEnabled := fs.Bool("auth-enabled", envBool("SIROQ_AUTH_ENABLED"), "Enable Control Plane authentication and 3-role RBAC")
	adminUser := fs.String("admin-user", envOrDefault("SIROQ_ADMIN_USER", "admin"), "Bootstrap Admin username when auth is enabled")
	adminPass := fs.String("admin-password", os.Getenv("SIROQ_ADMIN_PASSWORD"), "Bootstrap Admin password when auth is enabled")
	jwtSecret := fs.String("jwt-secret", os.Getenv("SIROQ_JWT_SECRET"), "HMAC-SHA256 secret for JWT session signing")
	otlpEndpoint := fs.String("otlp-endpoint", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"), "Optional OpenTelemetry OTLP/HTTP endpoint")
	jsonLogs := fs.Bool("json-logs", envBool("SIROQ_JSON_LOGS"), "Emit structured JSON logs via log/slog")
	if err := fs.Parse(args); err != nil {
		return err
	}

	mode, err := parseAuditMode(*auditMode)
	if err != nil {
		return err
	}

	logger := newLogger(*jsonLogs)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rt, err := app.StartAllInOne(ctx, app.AllInOneConfig{
		HTTPAddr:              *httpAddr,
		GRPCAddr:              *grpcAddr,
		GatewayAllowAnonymous: allowAnon,
		DataDir:               *dataDir,
		DBDriver:              *dbDriver,
		DBDSN:                 *dsn,
		NATSHost:              *natsHost,
		NATSPort:              *natsPort,
		Group:                 *group,
		EngineID:              *engineID,
		AllowExec:             *allowExec,
		Disabled:              splitCSV(*disabled),
		AuditMode:             mode,
		RetentionDays:         *retentionDays,
		Auth:                  buildCLIAuthConfig(*authEnabled, *adminUser, *adminPass, *jwtSecret),
		OTLPEndpoint:          *otlpEndpoint,
		Logger:                logger,
	})
	if err != nil {
		return err
	}

	<-ctx.Done()
	logger.Info("shutdown signal received")
	shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return rt.Shutdown(shutCtx)
}

func runControlPlane(args []string) error {
	fs := flag.NewFlagSet("control-plane", flag.ContinueOnError)
	httpAddr := fs.String("http-addr", "127.0.0.1:8080", "HTTP listen address")
	natsURL := fs.String("nats-url", "nats://127.0.0.1:4222", "External NATS server URL")
	dbDriver := fs.String("db-driver", "sqlite", "Database driver (sqlite or postgres)")
	dsn := fs.String("dsn", "", "Database DSN (PostgreSQL connection string or SQLite path)")
	dbPath := fs.String("db", "data/siroq.db", "SQLite database path (alias for --dsn when --db-driver=sqlite)")
	dataDir := fs.String("data-dir", "", "Local data directory for master.key fallback")
	authEnabled := fs.Bool("auth-enabled", envBool("SIROQ_AUTH_ENABLED"), "Enable Control Plane authentication and 3-role RBAC")
	adminUser := fs.String("admin-user", envOrDefault("SIROQ_ADMIN_USER", "admin"), "Bootstrap Admin username when auth is enabled")
	adminPass := fs.String("admin-password", os.Getenv("SIROQ_ADMIN_PASSWORD"), "Bootstrap Admin password when auth is enabled")
	jwtSecret := fs.String("jwt-secret", os.Getenv("SIROQ_JWT_SECRET"), "HMAC-SHA256 secret for JWT session signing")
	otlpEndpoint := fs.String("otlp-endpoint", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"), "Optional OpenTelemetry OTLP/HTTP endpoint")
	jsonLogs := fs.Bool("json-logs", envBool("SIROQ_JSON_LOGS"), "Emit structured JSON logs via log/slog")
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := newLogger(*jsonLogs)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rt, err := app.StartControlPlane(ctx, app.ControlPlaneConfig{
		HTTPAddr:     *httpAddr,
		NATSURL:      *natsURL,
		DBDriver:     *dbDriver,
		DBDSN:        *dsn,
		DBPath:       *dbPath,
		DataDir:      *dataDir,
		Auth:         buildCLIAuthConfig(*authEnabled, *adminUser, *adminPass, *jwtSecret),
		OTLPEndpoint: *otlpEndpoint,
		Logger:       logger,
	})
	if err != nil {
		return err
	}

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return rt.Shutdown(shutCtx)
}

func runAuditor(args []string) error {
	fs := flag.NewFlagSet("auditor", flag.ContinueOnError)
	natsURL := fs.String("nats-url", "nats://127.0.0.1:4222", "External NATS server URL")
	dbDriver := fs.String("db-driver", "sqlite", "Database driver (sqlite or postgres)")
	dsn := fs.String("dsn", "data/siroq.db", "Database DSN (SQLite file path or PostgreSQL URI)")
	consumer := fs.String("consumer", "siroq-auditor", "Durable JetStream pull consumer name")
	batchSize := fs.Int("batch-size", 100, "Maximum audit events per DB batch insert")
	flushInterval := fs.Duration("flush-interval", 200*time.Millisecond, "Maximum wait before flushing partial batch")
	purgeInterval := fs.Duration("purge-interval", 1*time.Hour, "Interval between retention purges")
	retentionDays := fs.Int("retention-days", 30, "Default audit retention period in days")
	metricsAddr := fs.String("metrics-addr", "", "Optional HTTP listen address for /metrics and /healthz (e.g. :9092)")
	otlpEndpoint := fs.String("otlp-endpoint", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"), "Optional OpenTelemetry OTLP/HTTP endpoint")
	jsonLogs := fs.Bool("json-logs", envBool("SIROQ_JSON_LOGS"), "Emit structured JSON logs via log/slog")
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := newLogger(*jsonLogs)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rt, err := app.StartAuditor(ctx, app.AuditorConfig{
		NATSURL:       *natsURL,
		DBDriver:      *dbDriver,
		DBDSN:         *dsn,
		ConsumerName:  *consumer,
		BatchSize:     *batchSize,
		FlushInterval: *flushInterval,
		PurgeInterval: *purgeInterval,
		RetentionDays: *retentionDays,
		MetricsAddr:   *metricsAddr,
		OTLPEndpoint:  *otlpEndpoint,
		Logger:        logger,
	})
	if err != nil {
		return err
	}

	<-ctx.Done()
	logger.Info("shutdown signal received")
	shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return rt.Shutdown(shutCtx)
}

func runEngine(args []string) error {
	fs := flag.NewFlagSet("engine", flag.ContinueOnError)
	natsURL := fs.String("nats-url", "nats://127.0.0.1:4222", "External NATS server URL")
	group := fs.String("group", "default", "Engine target group")
	engineID := fs.String("id", "", "Engine identifier")
	allowExec := fs.Bool("allow-exec", false, "Enable gocamel exec: component")
	disabled := fs.String("disable-components", "", "Comma-separated list of component schemes to disable")
	metricsAddr := fs.String("metrics-addr", "", "Optional HTTP listen address for /metrics and /healthz (e.g. :9091)")
	otlpEndpoint := fs.String("otlp-endpoint", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"), "Optional OpenTelemetry OTLP/HTTP endpoint")
	jsonLogs := fs.Bool("json-logs", envBool("SIROQ_JSON_LOGS"), "Emit structured JSON logs via log/slog")
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := newLogger(*jsonLogs)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rt, err := app.StartEngineWithConfig(ctx, app.EngineConfig{
		NATSURL:      *natsURL,
		Group:        *group,
		EngineID:     *engineID,
		MasterKey:    os.Getenv("SIROQ_MASTER_KEY"),
		Policy:       engine.ComponentPolicy{AllowExec: *allowExec, Disabled: splitCSV(*disabled)},
		MetricsAddr:  *metricsAddr,
		OTLPEndpoint: *otlpEndpoint,
		Logger:       logger,
	})
	if err != nil {
		return err
	}

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return rt.Shutdown(shutCtx)
}

func runCtl(args []string) error {
	defaultURL := os.Getenv("SIROQ_URL")
	if defaultURL == "" {
		defaultURL = "http://127.0.0.1:8080"
	}

	fs := flag.NewFlagSet("ctl", flag.ContinueOnError)
	baseURL := fs.String("url", defaultURL, "Siroq Control Plane URL")
	tokenFlag := fs.String("token", os.Getenv("SIROQ_TOKEN"), "Bearer JWT or Admin API key (defaults to SIROQ_TOKEN or ~/.siroq/token)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) == 0 {
		printCtlUsage()
		return nil
	}

	client := ctl.NewClient(*baseURL)
	if tok := strings.TrimSpace(*tokenFlag); tok != "" {
		client.Token = tok
	} else if savedTok := loadSavedToken(); savedTok != "" {
		client.Token = savedTok
	}
	if rest[0] == "audit" && len(rest) > 1 && rest[1] == "tail" {
		return runAuditTailCtl(client, rest[2:])
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	switch rest[0] {
	case "status":
		st, err := client.Status(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("Siroq %s — status: %s\n\n", st.Version, st.Status)
		fmt.Println("MEDIATIONS:")
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "NAME\tVERSION\tGROUP\tSTATUS")
		for _, m := range st.Mediations {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", m.Name, m.ActiveVersion, m.TargetGroup, m.Status)
		}
		_ = tw.Flush()

		fmt.Println("\nENGINES:")
		tw2 := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw2, "ENGINE ID\tGROUP\tRUNNING MEDIATIONS\tLAST SEEN")
		for _, e := range st.Engines {
			var parts []string
			for _, m := range e.Mediations {
				roleSuffix := ""
				if m.Role == "LEADER" || m.Role == "STANDBY" {
					roleSuffix = "/" + m.Role
				}
				parts = append(parts, fmt.Sprintf("%s@%s(%s%s)", m.Name, m.Version, m.State, roleSuffix))
			}
			fmt.Fprintf(tw2, "%s\t%s\t%s\t%s\n", e.EngineID, e.Group, strings.Join(parts, ", "), e.LastSeen.Format(time.RFC3339))
		}
		_ = tw2.Flush()
		return nil

	case "list":
		meds, err := client.ListMediations(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "NAME\tACTIVE VERSION\tGROUP\tSTATUS\tDESCRIPTION")
		for _, m := range meds {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", m.Name, m.ActiveVersion, m.TargetGroup, m.Status, m.Description)
		}
		return tw.Flush()

	case "deploy":
		dfs := flag.NewFlagSet("deploy", flag.ContinueOnError)
		wait := dfs.Bool("wait", false, "Wait until an engine reports the mediation RUNNING")
		if err := dfs.Parse(rest[1:]); err != nil {
			return err
		}
		if dfs.NArg() != 1 {
			return errors.New("usage: siroq ctl deploy [--wait] <bundle-dir-or-zip>")
		}
		res, err := client.Deploy(ctx, dfs.Arg(0))
		if err != nil {
			return err
		}
		fmt.Printf("Deployed %s@%s (group=%s, routes=%v)\n", res.Mediation.Name, res.Version.Version, res.Mediation.TargetGroup, res.Routes)
		if *wait {
			if err := client.WaitUntilRunning(ctx, res.Mediation.Name, res.Version.Version, 10*time.Second); err != nil {
				return err
			}
			fmt.Printf("Confirmed RUNNING on engine: %s@%s\n", res.Mediation.Name, res.Version.Version)
		}
		return nil

	case "validate":
		if len(rest) != 2 {
			return errors.New("usage: siroq ctl validate <bundle-dir-or-zip>")
		}
		res, err := client.Validate(ctx, rest[1])
		if err != nil {
			return err
		}
		fmt.Printf("Valid bundle: %s@%s (routes=%v)\n", res["name"], res["version"], res["routes"])
		return nil

	case "rollback":
		rfs := flag.NewFlagSet("rollback", flag.ContinueOnError)
		toVersion := rfs.String("to-version", "", "Target version to roll back to")
		wait := rfs.Bool("wait", false, "Wait until an engine reports the rolled-back version RUNNING")
		if err := rfs.Parse(rest[1:]); err != nil {
			return err
		}
		if rfs.NArg() != 1 || *toVersion == "" {
			return errors.New("usage: siroq ctl rollback --to-version <ver> [--wait] <mediation>")
		}
		res, err := client.Rollback(ctx, rfs.Arg(0), *toVersion)
		if err != nil {
			return err
		}
		fmt.Printf("Rolled back %s to %s\n", res.Mediation.Name, res.Version.Version)
		if *wait {
			if err := client.WaitUntilRunning(ctx, res.Mediation.Name, res.Version.Version, 10*time.Second); err != nil {
				return err
			}
			fmt.Printf("Confirmed RUNNING on engine: %s@%s\n", res.Mediation.Name, res.Version.Version)
		}
		return nil

	case "start", "stop":
		if len(rest) != 2 {
			return fmt.Errorf("usage: siroq ctl %s <mediation>", rest[0])
		}
		med, err := client.SetMediationState(ctx, rest[1], rest[0])
		if err != nil {
			return err
		}
		fmt.Printf("%s -> %s\n", med.Name, med.Status)
		return nil

	case "delete":
		if len(rest) != 2 {
			return errors.New("usage: siroq ctl delete <mediation>")
		}
		if err := client.DeleteMediation(ctx, rest[1]); err != nil {
			return err
		}
		fmt.Printf("Deleted mediation %s\n", rest[1])
		return nil

	case "versions":
		if len(rest) != 2 {
			return errors.New("usage: siroq ctl versions <mediation>")
		}
		versions, err := client.ListVersions(ctx, rest[1])
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "VERSION\tCHECKSUM\tCREATED BY\tCREATED AT")
		for _, v := range versions {
			shortSum := v.ChecksumSHA256
			if len(shortSum) > 12 {
				shortSum = shortSum[:12]
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", v.Version, shortSum, v.CreatedBy, v.CreatedAt.Format(time.RFC3339))
		}
		return tw.Flush()

	case "config":
		return runConfigCtl(ctx, client, rest[1:])

	case "audit":
		return runAuditCtl(ctx, client, rest[1:])

	case "replay":
		return runReplayCtl(ctx, client, rest[1:])

	case "dlq":
		return runDLQCtl(ctx, client, rest[1:])

	case "queue":
		return runQueueCtl(ctx, client, rest[1:])

	case "apikey":
		return runAPIKeyCtl(ctx, client, rest[1:])

	case "login":
		return runLoginCtl(ctx, client, rest[1:])

	case "users":
		return runUsersCtl(ctx, client, rest[1:])

	case "alerts":
		return runAlertsCtl(ctx, client, rest[1:])

	case "test":
		return runTest(rest[1:])

	default:
		printCtlUsage()
		return fmt.Errorf("unknown ctl command %q", rest[0])
	}
}

func runConfigCtl(ctx context.Context, client *ctl.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: siroq ctl config <set|list> ...")
	}
	switch args[0] {
	case "set":
		cfs := flag.NewFlagSet("config set", flag.ContinueOnError)
		scope := cfs.String("scope", "global", "Config scope (global or mediation name)")
		secret := cfs.Bool("secret", false, "Encrypt value as a secret")
		desc := cfs.String("desc", "", "Optional description")
		if err := cfs.Parse(args[1:]); err != nil {
			return err
		}
		if cfs.NArg() != 2 {
			return errors.New("usage: siroq ctl config set [--scope global] [--secret] <key> <value>")
		}
		view, err := client.SetConfig(ctx, *scope, cfs.Arg(0), cfs.Arg(1), *secret, *desc)
		if err != nil {
			return err
		}
		fmt.Printf("Saved %s/%s (secret=%v, value=%s)\n", view.Scope, view.Key, view.IsSecret, view.Value)
		return nil

	case "list":
		cfs := flag.NewFlagSet("config list", flag.ContinueOnError)
		scope := cfs.String("scope", "", "Filter by scope")
		if err := cfs.Parse(args[1:]); err != nil {
			return err
		}
		entries, err := client.ListConfig(ctx, *scope)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "SCOPE\tKEY\tVALUE\tSECRET\tUPDATED AT")
		for _, e := range entries {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%v\t%s\n", e.Scope, e.Key, e.Value, e.IsSecret, e.UpdatedAt.Format(time.RFC3339))
		}
		return tw.Flush()

	default:
		return fmt.Errorf("unknown config subcommand %q", args[0])
	}
}

func runAuditCtl(ctx context.Context, client *ctl.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: siroq ctl audit <list|get|tail> ...")
	}
	switch args[0] {
	case "list":
		afs := flag.NewFlagSet("audit list", flag.ContinueOnError)
		mediation := afs.String("mediation", "", "Filter by mediation name")
		route := afs.String("route", "", "Filter by route ID")
		status := afs.String("status", "", "Filter by status (OK|ERROR|DLQ|REPLAYED)")
		corrID := afs.String("correlation-id", "", "Filter by correlation ID")
		parentID := afs.String("parent-id", "", "Filter by parent exchange ID")
		engineID := afs.String("engine-id", "", "Filter by engine ID")
		sourceApp := afs.String("source", "", "Filter by source application")
		msgType := afs.String("type", "", "Filter by message type")
		fromRaw := afs.String("from", "", "Filter started_at >= RFC3339 timestamp")
		toRaw := afs.String("to", "", "Filter started_at <= RFC3339 timestamp")
		headerKey := afs.String("header-key", "", "Filter by input header key")
		headerVal := afs.String("header-value", "", "Filter by input header value")
		search := afs.String("search", "", "Substring search across IDs, URIs, and errors")
		limit := afs.Int("limit", 50, "Maximum results per page")
		offset := afs.Int("offset", 0, "Pagination offset")
		if err := afs.Parse(args[1:]); err != nil {
			return err
		}

		filter := store.AuditFilter{
			CorrelationID:    *corrID,
			ParentExchangeID: *parentID,
			MediationName:    *mediation,
			RouteID:          *route,
			EngineID:         *engineID,
			SourceApp:        *sourceApp,
			MessageType:      *msgType,
			Status:           *status,
			HeaderKey:        *headerKey,
			HeaderValue:      *headerVal,
			Search:           *search,
			Limit:            *limit,
			Offset:           *offset,
		}
		if *fromRaw != "" {
			t, err := time.Parse(time.RFC3339Nano, *fromRaw)
			if err != nil {
				return fmt.Errorf("invalid --from timestamp: %w", err)
			}
			filter.From = t
		}
		if *toRaw != "" {
			t, err := time.Parse(time.RFC3339Nano, *toRaw)
			if err != nil {
				return fmt.Errorf("invalid --to timestamp: %w", err)
			}
			filter.To = t
		}

		page, err := client.QueryAudit(ctx, filter)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "EXCHANGE ID\tSTARTED AT\tMEDIATION\tROUTE\tSTATUS\tDURATION\tCORRELATION ID\tERROR")
		for _, ex := range page.Exchanges {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%dms\t%s\t%s\n",
				ex.ID,
				ex.StartedAt.Format(time.RFC3339),
				ex.MediationName,
				ex.RouteID,
				ex.Status,
				ex.DurationMs,
				ex.CorrelationID,
				truncateText(ex.ErrorMessage, 60),
			)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		fmt.Printf("Showing %d of %d matching exchanges\n", len(page.Exchanges), page.Total)
		return nil

	case "get":
		afs := flag.NewFlagSet("audit get", flag.ContinueOnError)
		payloadSide := afs.String("payload", "", "Fetch payload side (in or out)")
		if err := afs.Parse(args[1:]); err != nil {
			return err
		}
		if afs.NArg() != 1 {
			return errors.New("usage: siroq ctl audit get [--payload in|out] <exchange-id>")
		}
		id := afs.Arg(0)

		if *payloadSide != "" {
			data, contentType, err := client.GetAuditPayload(ctx, id, *payloadSide)
			if err != nil {
				return err
			}
			fmt.Printf("# Payload (%s, %d bytes, %s)\n%s\n", *payloadSide, len(data), contentType, string(data))
			return nil
		}

		ex, err := client.GetAudit(ctx, id)
		if err != nil {
			return err
		}
		fmt.Printf("Exchange ID:      %s\n", ex.ID)
		fmt.Printf("Correlation ID:   %s\n", ex.CorrelationID)
		if ex.ParentExchangeID != "" {
			fmt.Printf("Parent ID:        %s\n", ex.ParentExchangeID)
		}
		fmt.Printf("Mediation:        %s@%s\n", ex.MediationName, ex.MediationVersion)
		fmt.Printf("Route:            %s\n", ex.RouteID)
		fmt.Printf("Engine:           %s\n", ex.EngineID)
		fmt.Printf("Status:           %s\n", ex.Status)
		fmt.Printf("Started At:       %s (%dms)\n", ex.StartedAt.Format(time.RFC3339Nano), ex.DurationMs)
		if ex.FromURI != "" {
			fmt.Printf("From URI:         %s\n", ex.FromURI)
		}
		if ex.ReplayedBy != "" {
			fmt.Printf("Replayed By:      %s\n", ex.ReplayedBy)
		}
		if ex.ErrorMessage != "" {
			fmt.Printf("Error (%s): %s\n", ex.ErrorType, ex.ErrorMessage)
		}
		if len(ex.HeadersIn) > 0 {
			fmt.Printf("Headers In:       %v\n", ex.HeadersIn)
		}
		if len(ex.HeadersOut) > 0 {
			fmt.Printf("Headers Out:      %v\n", ex.HeadersOut)
		}
		fmt.Printf("Body In:          %d bytes (ref=%q)\n", ex.BodyInSize, ex.BodyInRef)
		if len(ex.BodyInInline) > 0 {
			fmt.Printf("  %s\n", string(ex.BodyInInline))
		}
		fmt.Printf("Body Out:         %d bytes (ref=%q)\n", ex.BodyOutSize, ex.BodyOutRef)
		if len(ex.BodyOutInline) > 0 {
			fmt.Printf("  %s\n", string(ex.BodyOutInline))
		}
		if len(ex.Steps) > 0 {
			fmt.Println("\nSTEPS:")
			tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
			fmt.Fprintln(tw, "#\tPROCESSOR\tSTATUS\tDURATION\tERROR")
			for _, st := range ex.Steps {
				fmt.Fprintf(tw, "%d\t%s\t%s\t%dms\t%s\n", st.StepIndex, st.ProcessorID, st.Status, st.DurationMs, st.ErrorMessage)
			}
			_ = tw.Flush()
		}
		return nil

	default:
		return fmt.Errorf("unknown audit subcommand %q", args[0])
	}
}

func runAuditTailCtl(client *ctl.Client, args []string) error {
	fs := flag.NewFlagSet("audit tail", flag.ContinueOnError)
	mediation := fs.String("mediation", "", "Filter by mediation name")
	route := fs.String("route", "", "Filter by route ID")
	status := fs.String("status", "", "Filter by status")
	interval := fs.Duration("interval", 1*time.Second, "Polling interval")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *interval <= 0 {
		*interval = 1 * time.Second
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	seen := make(map[string]time.Time)
	lastFrom := time.Now().UTC().Add(-5 * time.Second)

	pollOnce := func() {
		reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		page, err := client.QueryAudit(reqCtx, store.AuditFilter{
			MediationName: *mediation,
			RouteID:       *route,
			Status:        *status,
			From:          lastFrom,
			Limit:         100,
		})
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "audit tail poll error: %v\n", err)
			}
			return
		}

		// QueryAudit returns newest-first; print newly seen entries oldest-first.
		for i := len(page.Exchanges) - 1; i >= 0; i-- {
			ex := page.Exchanges[i]
			if _, ok := seen[ex.ID]; ok {
				continue
			}
			seen[ex.ID] = ex.StartedAt
			if ex.StartedAt.After(lastFrom) {
				lastFrom = ex.StartedAt.Add(-1 * time.Second)
			}
			fmt.Printf("%s  %-8s  %s/%s  id=%s  corr=%s  %dms",
				ex.StartedAt.Format(time.RFC3339),
				ex.Status,
				ex.MediationName,
				ex.RouteID,
				ex.ID,
				ex.CorrelationID,
				ex.DurationMs,
			)
			if ex.ErrorMessage != "" {
				fmt.Printf("  err=%q", truncateText(ex.ErrorMessage, 80))
			}
			fmt.Println()
		}

		// Bound memory of seen set to entries around lastFrom.
		cutoff := lastFrom.Add(-10 * time.Second)
		for id, ts := range seen {
			if ts.Before(cutoff) {
				delete(seen, id)
			}
		}
	}

	pollOnce()
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			pollOnce()
		}
	}
}

func runReplayCtl(ctx context.Context, client *ctl.Client, args []string) error {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	body := fs.String("body", "", "Override input payload body")
	bodyBase64 := fs.String("body-base64", "", "Override input payload body (base64)")
	var headers headerSliceFlag
	fs.Var(&headers, "header", "Override input header K=V (repeatable)")
	reason := fs.String("reason", "", "Reason for replay")
	engineID := fs.String("engine", "", "Target specific engine ID")
	replayedBy := fs.String("replayed-by", "", "Actor initiating the replay")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: siroq ctl replay [--body ...] [--header K=V] [--reason ...] [--engine ...] [--replayed-by ...] <exchange-id>")
	}

	bodySet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "body" {
			bodySet = true
		}
	})

	overrideHeaders, err := parseHeaderPairs(headers)
	if err != nil {
		return err
	}

	input := controlplane.AuditReplayInput{
		ReplayedBy:         *replayedBy,
		Reason:             *reason,
		OverrideHeaders:    overrideHeaders,
		OverrideBodyBase64: *bodyBase64,
		TargetEngineID:     *engineID,
	}
	if bodySet {
		b := *body
		input.OverrideBody = &b
	}

	res, err := client.ReplayAudit(ctx, fs.Arg(0), input)
	if err != nil {
		return err
	}
	printReplayResult(res)
	return nil
}

func runDLQCtl(ctx context.Context, client *ctl.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: siroq ctl dlq <list|get|replay|replay-batch|delete|purge> ...")
	}
	switch args[0] {
	case "list":
		dfs := flag.NewFlagSet("dlq list", flag.ContinueOnError)
		subject := dfs.String("subject", "", "Filter by NATS subject pattern")
		limit := dfs.Int("limit", 50, "Maximum DLQ messages to list")
		if err := dfs.Parse(args[1:]); err != nil {
			return err
		}
		msgs, err := client.ListDLQ(ctx, *subject, *limit)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "SEQ\tTIMESTAMP\tMEDIATION\tROUTE\tEXCHANGE ID\tSIZE\tERROR")
		for _, m := range msgs {
			fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%d\t%s\n",
				m.Sequence,
				m.Timestamp.Format(time.RFC3339),
				m.MediationName,
				m.RouteID,
				m.ExchangeID,
				m.BodySize,
				truncateText(m.Error, 60),
			)
		}
		return tw.Flush()

	case "get":
		if len(args) != 2 {
			return errors.New("usage: siroq ctl dlq get <seq>")
		}
		seq, err := strconv.ParseUint(args[1], 10, 64)
		if err != nil || seq == 0 {
			return fmt.Errorf("invalid DLQ sequence %q", args[1])
		}
		msg, err := client.GetDLQ(ctx, seq)
		if err != nil {
			return err
		}
		fmt.Printf("Sequence:       %d\n", msg.Sequence)
		fmt.Printf("Subject:        %s\n", msg.Subject)
		fmt.Printf("Timestamp:      %s\n", msg.Timestamp.Format(time.RFC3339Nano))
		fmt.Printf("Mediation:      %s\n", msg.MediationName)
		fmt.Printf("Route:          %s\n", msg.RouteID)
		fmt.Printf("Exchange ID:    %s\n", msg.ExchangeID)
		fmt.Printf("Correlation ID: %s\n", msg.CorrelationID)
		if msg.Error != "" {
			fmt.Printf("Error:          %s\n", msg.Error)
		}
		if len(msg.Headers) > 0 {
			fmt.Printf("Headers:        %v\n", msg.Headers)
		}
		fmt.Printf("Body (%d bytes):\n%s\n", msg.BodySize, string(msg.Body))
		return nil

	case "replay":
		dfs := flag.NewFlagSet("dlq replay", flag.ContinueOnError)
		body := dfs.String("body", "", "Override input payload body")
		bodyBase64 := dfs.String("body-base64", "", "Override input payload body (base64)")
		var headers headerSliceFlag
		dfs.Var(&headers, "header", "Override input header K=V (repeatable)")
		reason := dfs.String("reason", "", "Reason for replay")
		replayedBy := dfs.String("replayed-by", "", "Actor initiating the replay")
		keep := dfs.Bool("keep", false, "Keep message in DLQ after successful replay")
		if err := dfs.Parse(args[1:]); err != nil {
			return err
		}
		if dfs.NArg() != 1 {
			return errors.New("usage: siroq ctl dlq replay [--body ...] [--header K=V] [--reason ...] [--replayed-by ...] [--keep] <seq>")
		}
		seq, err := strconv.ParseUint(dfs.Arg(0), 10, 64)
		if err != nil || seq == 0 {
			return fmt.Errorf("invalid DLQ sequence %q", dfs.Arg(0))
		}

		bodySet := false
		dfs.Visit(func(f *flag.Flag) {
			if f.Name == "body" {
				bodySet = true
			}
		})
		overrideHeaders, err := parseHeaderPairs(headers)
		if err != nil {
			return err
		}

		input := controlplane.DLQReplayInput{
			ReplayedBy:         *replayedBy,
			Reason:             *reason,
			OverrideHeaders:    overrideHeaders,
			OverrideBodyBase64: *bodyBase64,
		}
		if bodySet {
			b := *body
			input.OverrideBody = &b
		}
		if *keep {
			del := false
			input.DeleteOnSuccess = &del
		}

		res, err := client.ReplayDLQ(ctx, seq, input)
		if err != nil {
			return err
		}
		printReplayResult(res)
		return nil

	case "replay-batch":
		dfs := flag.NewFlagSet("dlq replay-batch", flag.ContinueOnError)
		subject := dfs.String("subject", "", "Filter by NATS subject pattern")
		mediation := dfs.String("mediation", "", "Filter by mediation name")
		route := dfs.String("route", "", "Filter by route ID")
		limit := dfs.Int("limit", 50, "Maximum DLQ messages to replay")
		reason := dfs.String("reason", "", "Reason for batch replay")
		replayedBy := dfs.String("replayed-by", "", "Actor initiating the replay")
		keep := dfs.Bool("keep", false, "Keep messages in DLQ after successful replay")
		if err := dfs.Parse(args[1:]); err != nil {
			return err
		}
		req := replay.DLQBatchReplayRequest{
			Subject:       *subject,
			MediationName: *mediation,
			RouteID:       *route,
			Limit:         *limit,
			ReplayedBy:    *replayedBy,
			Reason:        *reason,
		}
		if *keep {
			del := false
			req.DeleteOnSuccess = &del
		}
		res, err := client.ReplayDLQBatch(ctx, req)
		if err != nil {
			return err
		}
		fmt.Printf("Batch replay: attempted=%d succeeded=%d failed=%d\n", res.Attempted, res.Succeeded, res.Failed)
		return nil

	case "delete":
		if len(args) != 2 {
			return errors.New("usage: siroq ctl dlq delete <seq>")
		}
		seq, err := strconv.ParseUint(args[1], 10, 64)
		if err != nil || seq == 0 {
			return fmt.Errorf("invalid DLQ sequence %q", args[1])
		}
		if err := client.DeleteDLQ(ctx, seq); err != nil {
			return err
		}
		fmt.Printf("Deleted DLQ message %d\n", seq)
		return nil

	case "purge":
		dfs := flag.NewFlagSet("dlq purge", flag.ContinueOnError)
		subject := dfs.String("subject", "", "Optional subject filter to purge")
		if err := dfs.Parse(args[1:]); err != nil {
			return err
		}
		if err := client.PurgeDLQ(ctx, *subject); err != nil {
			return err
		}
		if *subject != "" {
			fmt.Printf("Purged DLQ messages matching %q\n", *subject)
		} else {
			fmt.Println("Purged all DLQ messages")
		}
		return nil

	default:
		return fmt.Errorf("unknown dlq subcommand %q", args[0])
	}
}

func runQueueCtl(ctx context.Context, client *ctl.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: siroq ctl queue <streams|list|get|copy|move|delete> ...")
	}
	switch args[0] {
	case "streams":
		streams, err := client.ListStreams(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "STREAM\tMESSAGES\tBYTES\tCONSUMERS\tSUBJECTS")
		for _, s := range streams {
			fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%s\n", s.Name, s.Messages, s.Bytes, s.Consumers, strings.Join(s.Subjects, ","))
		}
		return tw.Flush()

	case "list":
		qfs := flag.NewFlagSet("queue list", flag.ContinueOnError)
		stream := qfs.String("stream", broker.StreamMessages, "JetStream stream name (SIROQ_MSG, SIROQ_DLQ, SIROQ_AUDIT, SIROQ_EVENTS)")
		subject := qfs.String("subject", "", "Optional NATS subject filter")
		limit := qfs.Int("limit", 50, "Maximum messages to list")
		if err := qfs.Parse(args[1:]); err != nil {
			return err
		}
		msgs, err := client.ListStreamMessages(ctx, *stream, *subject, *limit)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "SEQ\tTIMESTAMP\tSUBJECT\tSIZE\tPREVIEW")
		for _, m := range msgs {
			fmt.Fprintf(tw, "%d\t%s\t%s\t%d\t%s\n", m.Sequence, m.Timestamp.Format(time.RFC3339), m.Subject, m.BodySize, truncateText(string(m.Body), 60))
		}
		return tw.Flush()

	case "get":
		qfs := flag.NewFlagSet("queue get", flag.ContinueOnError)
		stream := qfs.String("stream", broker.StreamMessages, "JetStream stream name")
		if err := qfs.Parse(args[1:]); err != nil {
			return err
		}
		if qfs.NArg() != 1 {
			return errors.New("usage: siroq ctl queue get [--stream SIROQ_MSG] <seq>")
		}
		seq, err := strconv.ParseUint(qfs.Arg(0), 10, 64)
		if err != nil || seq == 0 {
			return fmt.Errorf("invalid sequence %q", qfs.Arg(0))
		}
		msg, err := client.GetStreamMessage(ctx, *stream, seq)
		if err != nil {
			return err
		}
		fmt.Printf("Stream:   %s\nSequence: %d\nSubject:  %s\nTime:     %s\n", *stream, msg.Sequence, msg.Subject, msg.Timestamp.Format(time.RFC3339Nano))
		if len(msg.Headers) > 0 {
			fmt.Printf("Headers:  %v\n", msg.Headers)
		}
		fmt.Printf("Body (%d bytes):\n%s\n", msg.BodySize, string(msg.Body))
		return nil

	case "copy", "move":
		mode := args[0]
		qfs := flag.NewFlagSet("queue "+mode, flag.ContinueOnError)
		fromStream := qfs.String("from-stream", broker.StreamDLQ, "Source JetStream stream name")
		toSubject := qfs.String("to", "", "Target NATS queue subject (e.g. siroq.msg.orders.in)")
		reason := qfs.String("reason", "", "Optional audit reason for transfer")
		body := qfs.String("body", "", "Optional override payload body")
		var headers headerSliceFlag
		qfs.Var(&headers, "header", "Optional override header K=V (repeatable)")
		if err := qfs.Parse(args[1:]); err != nil {
			return err
		}
		if qfs.NArg() != 1 || strings.TrimSpace(*toSubject) == "" {
			return fmt.Errorf("usage: siroq ctl queue %s --from-stream <STREAM> --to <subject> [--reason ...] <seq>", mode)
		}
		seq, err := strconv.ParseUint(qfs.Arg(0), 10, 64)
		if err != nil || seq == 0 {
			return fmt.Errorf("invalid sequence %q", qfs.Arg(0))
		}
		overrideHeaders, err := parseHeaderPairs(headers)
		if err != nil {
			return err
		}
		bodySet := false
		qfs.Visit(func(f *flag.Flag) {
			if f.Name == "body" {
				bodySet = true
			}
		})
		input := controlplane.StreamTransferInput{
			TargetSubject:   *toSubject,
			Reason:          *reason,
			OverrideHeaders: overrideHeaders,
		}
		if bodySet {
			b := *body
			input.OverrideBody = &b
		}
		var res *broker.TransferMessageResult
		if mode == "move" {
			res, err = client.MoveStreamMessage(ctx, *fromStream, seq, input)
		} else {
			res, err = client.CopyStreamMessage(ctx, *fromStream, seq, input)
		}
		if err != nil {
			return err
		}
		fmt.Printf("%s %s#%d (%s) -> %s#%d (%s) [deletedSource=%v]\n",
			strings.ToUpper(res.Mode), res.SourceStream, res.SourceSeq, res.SourceSubject,
			res.TargetStream, res.TargetSeq, res.TargetSubject, res.DeletedSource)
		return nil

	case "delete":
		qfs := flag.NewFlagSet("queue delete", flag.ContinueOnError)
		stream := qfs.String("stream", broker.StreamMessages, "JetStream stream name")
		if err := qfs.Parse(args[1:]); err != nil {
			return err
		}
		if qfs.NArg() != 1 {
			return errors.New("usage: siroq ctl queue delete --stream <STREAM> <seq>")
		}
		seq, err := strconv.ParseUint(qfs.Arg(0), 10, 64)
		if err != nil || seq == 0 {
			return fmt.Errorf("invalid sequence %q", qfs.Arg(0))
		}
		if err := client.DeleteStreamMessage(ctx, *stream, seq); err != nil {
			return err
		}
		fmt.Printf("Deleted %s#%d\n", *stream, seq)
		return nil

	default:
		return fmt.Errorf("unknown queue subcommand %q", args[0])
	}
}

type headerSliceFlag []string

func (h *headerSliceFlag) String() string {
	return strings.Join(*h, ",")
}

func (h *headerSliceFlag) Set(val string) error {
	*h = append(*h, val)
	return nil
}

func parseHeaderPairs(pairs []string) (map[string]string, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(pairs))
	for _, p := range pairs {
		k, v, ok := strings.Cut(p, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("invalid header %q (expected KEY=VALUE)", p)
		}
		out[strings.TrimSpace(k)] = v
	}
	return out, nil
}

func parseAuditMode(raw string) (audit.PublishMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(audit.ModeBestEffort):
		return audit.ModeBestEffort, nil
	case string(audit.ModeStrictAck):
		return audit.ModeStrictAck, nil
	default:
		return "", fmt.Errorf("invalid --audit-mode %q (expected 'best-effort' or 'strict-ack')", raw)
	}
}

func printReplayResult(res *broker.ReplayResult) {
	fmt.Printf("Replay status=%s exchangeId=%s engineId=%s mediation=%s route=%s duration=%dms",
		res.Status, res.ExchangeID, res.EngineID, res.MediationName, res.RouteID, res.DurationMs)
	if res.Error != "" {
		fmt.Printf(" error=%q", res.Error)
	}
	fmt.Println()
}

func truncateText(s string, max int) string {
	if max <= 3 || len(s) <= max {
		return s
	}
	return s[:max-3] + "..."
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func runGateway(args []string) error {
	fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
	grpcAddr := fs.String("grpc-addr", "127.0.0.1:9443", "gRPC SDK gateway listen address")
	httpAddr := fs.String("http-addr", "127.0.0.1:8081", "HTTP/JSON fallback listen address (empty to disable)")
	natsURL := fs.String("nats-url", "nats://127.0.0.1:4222", "External NATS server URL")
	allowAnon := fs.Bool("allow-anonymous", false, "Allow unauthenticated SDK calls (dev only)")
	tlsCert := fs.String("tls-cert", "", "TLS server certificate PEM path")
	tlsKey := fs.String("tls-key", "", "TLS server key PEM path")
	tlsClientCA := fs.String("tls-client-ca", "", "Optional client CA PEM path to enable mTLS")
	otlpEndpoint := fs.String("otlp-endpoint", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"), "Optional OpenTelemetry OTLP/HTTP endpoint")
	jsonLogs := fs.Bool("json-logs", envBool("SIROQ_JSON_LOGS"), "Emit structured JSON logs via log/slog")
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := newLogger(*jsonLogs)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rt, err := app.StartGateway(ctx, app.GatewayConfig{
		GRPCAddr:        *grpcAddr,
		HTTPAddr:        *httpAddr,
		NATSURL:         *natsURL,
		AllowAnonymous:  *allowAnon,
		TLSCertFile:     *tlsCert,
		TLSKeyFile:      *tlsKey,
		TLSClientCAFile: *tlsClientCA,
		OTLPEndpoint:    *otlpEndpoint,
		Logger:          logger,
	})
	if err != nil {
		return err
	}

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return rt.Shutdown(shutCtx)
}

func runAPIKeyCtl(ctx context.Context, client *ctl.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: siroq ctl apikey <create|list|revoke> ...")
	}
	switch args[0] {
	case "create":
		afs := flag.NewFlagSet("apikey create", flag.ContinueOnError)
		name := afs.String("name", "", "Key display name")
		source := afs.String("source", "", "Optional source_app restriction")
		pub := afs.String("publish", "", "Comma-separated allowed publish destinations (e.g. orders.>)")
		sub := afs.String("subscribe", "", "Comma-separated allowed subscribe destinations")
		if err := afs.Parse(args[1:]); err != nil {
			return err
		}
		if strings.TrimSpace(*name) == "" && afs.NArg() == 1 {
			*name = afs.Arg(0)
		}
		res, err := client.CreateSDKKey(ctx, controlplane.CreateSDKKeyParams{
			Name:             *name,
			SourceApp:        *source,
			AllowedPublish:   splitCSV(*pub),
			AllowedSubscribe: splitCSV(*sub),
		})
		if err != nil {
			return err
		}
		fmt.Printf("Created SDK API key %q\nAPI Key (save now, shown once): %s\nHash: %s\n", res.Policy.Name, res.APIKey, res.Policy.KeyHash)
		return nil

	case "list":
		keys, err := client.ListSDKKeys(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "NAME\tSOURCE\tPUBLISH\tSUBSCRIBE\tHASH")
		for _, k := range keys {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n",
				k.Name, k.SourceApp, strings.Join(k.AllowedPublish, ","), strings.Join(k.AllowedSubscribe, ","), truncateText(k.KeyHash, 16))
		}
		return tw.Flush()

	case "revoke":
		if len(args) != 2 {
			return errors.New("usage: siroq ctl apikey revoke <key-hash>")
		}
		if err := client.RevokeSDKKey(ctx, args[1]); err != nil {
			return err
		}
		fmt.Printf("Revoked SDK API key %s\n", args[1])
		return nil

	default:
		return fmt.Errorf("unknown apikey subcommand %q", args[0])
	}
}

func runLoginCtl(ctx context.Context, client *ctl.Client, args []string) error {
	fs := flag.NewFlagSet("login", flag.ContinueOnError)
	username := fs.String("username", "admin", "Username")
	password := fs.String("password", "", "Password")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*password) == "" {
		return errors.New("usage: siroq ctl login --username <user> --password <pass>")
	}
	res, err := client.Login(ctx, *username, *password)
	if err != nil {
		return err
	}
	if res.Token != "" {
		if err := saveToken(res.Token); err != nil {
			fmt.Fprintf(os.Stderr, "warning: could not save token locally: %v\n", err)
		}
	}
	fmt.Printf("Logged in as %s (role=%s)\n", res.User.Username, res.User.Role)
	return nil
}

func runUsersCtl(ctx context.Context, client *ctl.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: siroq ctl users <list|create|delete> ...")
	}
	switch args[0] {
	case "list":
		users, err := client.ListUsers(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "USERNAME\tROLE\tEMAIL\tENABLED\tCREATED AT")
		for _, u := range users {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%v\t%s\n", u.Username, u.Role, u.Email, u.Enabled, u.CreatedAt.Format(time.RFC3339))
		}
		return tw.Flush()

	case "create":
		ufs := flag.NewFlagSet("users create", flag.ContinueOnError)
		username := ufs.String("username", "", "Username")
		password := ufs.String("password", "", "Password (min 6 chars)")
		email := ufs.String("email", "", "Email address")
		role := ufs.String("role", string(auth.RoleViewer), "RBAC role (Viewer, Operator, Admin)")
		if err := ufs.Parse(args[1:]); err != nil {
			return err
		}
		u, err := client.CreateUser(ctx, controlplane.CreateUserParams{
			Username: *username,
			Password: *password,
			Email:    *email,
			Role:     *role,
		})
		if err != nil {
			return err
		}
		fmt.Printf("Saved user %s (role=%s)\n", u.Username, u.Role)
		return nil

	case "delete":
		if len(args) != 2 {
			return errors.New("usage: siroq ctl users delete <username>")
		}
		if err := client.DeleteUser(ctx, args[1]); err != nil {
			return err
		}
		fmt.Printf("Deleted user %s\n", args[1])
		return nil

	default:
		return fmt.Errorf("unknown users subcommand %q", args[0])
	}
}

func runAlertsCtl(ctx context.Context, client *ctl.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: siroq ctl alerts <rules|events|add-rule|delete-rule> ...")
	}
	switch args[0] {
	case "rules":
		rules, err := client.ListAlertRules(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "ID\tNAME\tCONDITION\tENABLED\tCOOLDOWN\tTHRESHOLD")
		for _, r := range rules {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%v\t%ds\t%s\n", r.ID, r.Name, r.ConditionType, r.Enabled, r.CooldownSec, r.ThresholdJSON)
		}
		return tw.Flush()

	case "events":
		efs := flag.NewFlagSet("alerts events", flag.ContinueOnError)
		limit := efs.Int("limit", 50, "Maximum events to list")
		if err := efs.Parse(args[1:]); err != nil {
			return err
		}
		events, err := client.ListAlertEvents(ctx, *limit)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "TRIGGERED AT\tRULE ID\tSEVERITY\tSUMMARY")
		for _, ev := range events {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", ev.TriggeredAt.Format(time.RFC3339), ev.RuleID, ev.Severity, truncateText(ev.Summary, 80))
		}
		return tw.Flush()

	case "add-rule":
		afs := flag.NewFlagSet("alerts add-rule", flag.ContinueOnError)
		name := afs.String("name", "", "Rule name")
		cond := afs.String("condition", "dlq_depth", "Condition type (dlq_depth|engine_offline|mediation_failed|error_rate)")
		threshold := afs.String("threshold", `{"maxDlq":10}`, "Threshold JSON")
		channels := afs.String("channels", `[]`, "Channels JSON array")
		cooldown := afs.Int("cooldown", 300, "Cooldown in seconds")
		if err := afs.Parse(args[1:]); err != nil {
			return err
		}
		saved, err := client.UpsertAlertRule(ctx, store.AlertRule{
			Name:          *name,
			ConditionType: *cond,
			ThresholdJSON: *threshold,
			ChannelsJSON:  *channels,
			CooldownSec:   *cooldown,
			Enabled:       true,
		})
		if err != nil {
			return err
		}
		fmt.Printf("Saved alert rule %s (%s, id=%s)\n", saved.Name, saved.ConditionType, saved.ID)
		return nil

	case "delete-rule":
		if len(args) != 2 {
			return errors.New("usage: siroq ctl alerts delete-rule <id>")
		}
		if err := client.DeleteAlertRule(ctx, args[1]); err != nil {
			return err
		}
		fmt.Printf("Deleted alert rule %s\n", args[1])
		return nil

	default:
		return fmt.Errorf("unknown alerts subcommand %q", args[0])
	}
}

func newLogger(jsonOutput bool) *slog.Logger {
	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	if jsonOutput {
		return slog.New(slog.NewJSONHandler(os.Stdout, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stdout, opts))
}

func envBool(key string) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	return v == "1" || v == "true" || v == "yes"
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func buildCLIAuthConfig(enabled bool, adminUser, adminPass, jwtSecret string) app.AuthConfig {
	cfg := app.AuthConfig{
		Enabled:       enabled,
		AdminUsername: adminUser,
		AdminPassword: adminPass,
		JWTSecret:     jwtSecret,
		SecureCookies: envBool("SIROQ_SECURE_COOKIES"),
	}
	if issuer := strings.TrimSpace(os.Getenv("SIROQ_OIDC_ISSUER_URL")); issuer != "" {
		cfg.OIDC = &auth.OIDCConfig{
			IssuerURL:      issuer,
			ClientID:       os.Getenv("SIROQ_OIDC_CLIENT_ID"),
			ClientSecret:   os.Getenv("SIROQ_OIDC_CLIENT_SECRET"),
			RedirectURL:    os.Getenv("SIROQ_OIDC_REDIRECT_URL"),
			AdminGroups:    splitCSV(os.Getenv("SIROQ_OIDC_ADMIN_GROUPS")),
			OperatorGroups: splitCSV(os.Getenv("SIROQ_OIDC_OPERATOR_GROUPS")),
			ViewerGroups:   splitCSV(os.Getenv("SIROQ_OIDC_VIEWER_GROUPS")),
		}
	}
	return cfg
}

func tokenFilePath() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".siroq", "token")
}

func saveToken(tok string) error {
	p := tokenFilePath()
	if p == "" {
		return errors.New("cannot resolve user home directory")
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	return os.WriteFile(p, []byte(strings.TrimSpace(tok)+"\n"), 0o600)
}

func loadSavedToken() string {
	p := tokenFilePath()
	if p == "" {
		return ""
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func runTest(args []string) error {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fileFilter := fs.String("file", "", "Optional test suite file filter (e.g. orders.test.yaml)")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON test report")
	allowExec := fs.Bool("allow-exec", false, "Enable gocamel exec: component during local tests")
	verbose := fs.Bool("verbose", false, "Show script console logs during test execution")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: siroq test [--file <suite.yaml>] [--json] [--verbose] <bundle-dir-or-zip>")
	}

	var logger *slog.Logger
	if *verbose {
		logger = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	report, err := testrunner.RunPath(ctx, fs.Arg(0), testrunner.RunOptions{
		FileFilter: *fileFilter,
		Policy:     engine.ComponentPolicy{AllowExec: *allowExec},
		Logger:     logger,
	})
	if err != nil {
		return err
	}

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(report); err != nil {
			return err
		}
	} else {
		fmt.Printf("Testing mediation %s@%s\n", report.Mediation, report.Version)
		for _, sr := range report.Suites {
			fmt.Printf("\nSuite %s (%v)\n", sr.File, sr.Duration.Round(time.Millisecond))
			for _, cr := range sr.Cases {
				mark := "PASS"
				if !cr.Passed {
					mark = "FAIL"
				}
				fmt.Printf("  [%s] %s (route=%s, %v)\n", mark, cr.Name, cr.Route, cr.Duration.Round(time.Millisecond))
				for _, f := range cr.Failures {
					fmt.Printf("        - %s\n", f)
				}
			}
		}
		fmt.Printf("\nSummary: %d passed, %d failed (%v)\n", report.Passed, report.Failed, report.Duration.Round(time.Millisecond))
	}

	if !report.OK() {
		return fmt.Errorf("%d test case(s) failed", report.Failed)
	}
	return nil
}

func runInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	tmpl := fs.String("template", scaffold.TemplateNATSJS, "Mediation template (nats-js, minimal, timer, http-bridge)")
	dir := fs.String("dir", "", "Target directory (defaults to ./<name>, or current directory when name is '.')")
	nameFlag := fs.String("name", "", "Explicit mediation name (useful when initializing '.')")
	group := fs.String("group", "default", "Target engine group in mediation.yaml")
	desc := fs.String("desc", "", "Optional mediation description")
	noSkill := fs.Bool("no-skill", false, "Do not scaffold the embedded AI skill into .agents/skills/siroq-mediation/")
	skillTarget := fs.String("skill-target", scaffold.SkillTargetAgents, "AI skill target when scaffolding (agents, claude, cursor, codex, antigravity, all)")
	force := fs.Bool("force", false, "Overwrite existing files in target directory")
	listTemplates := fs.Bool("list-templates", false, "List available mediation templates and exit")
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, `Usage:
  siroq init [flags] <name|.>

Examples:
  siroq init my-orders
  siroq init my-orders --template http-bridge
  siroq init . --template minimal
  siroq init --list-templates

Flags:
`)
		fs.PrintDefaults()
	}

	positional, err := parseInterspersedFlags(fs, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	if *listTemplates {
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "TEMPLATE\tDESCRIPTION")
		for _, t := range scaffold.Templates() {
			fmt.Fprintf(tw, "%s\t%s\n", t.Name, t.Description)
		}
		return tw.Flush()
	}

	if len(positional) > 1 {
		return errors.New("usage: siroq init [flags] <name|.>")
	}

	var medName, targetDir string
	if len(positional) == 1 {
		arg := strings.TrimSpace(positional[0])
		if arg == "." {
			targetDir = "."
			if strings.TrimSpace(*nameFlag) != "" {
				medName = *nameFlag
			} else {
				cwd, cwdErr := os.Getwd()
				if cwdErr != nil {
					return fmt.Errorf("resolving current working directory: %w", cwdErr)
				}
				medName = scaffold.SanitizeMediationName(filepath.Base(cwd))
			}
		} else {
			medName = arg
		}
	} else if strings.TrimSpace(*nameFlag) != "" {
		medName = *nameFlag
	} else {
		fs.Usage()
		return errors.New("mediation name is required (e.g. 'siroq init my-orders' or 'siroq init .')")
	}

	if strings.TrimSpace(*dir) != "" {
		targetDir = *dir
	} else if targetDir == "" {
		targetDir = medName
	}

	res, err := scaffold.Init(scaffold.InitOptions{
		Name:         medName,
		Dir:          targetDir,
		Template:     *tmpl,
		TargetGroup:  *group,
		Description:  *desc,
		IncludeSkill: !*noSkill,
		SkillTarget:  *skillTarget,
		Force:        *force,
	})
	if err != nil {
		return err
	}

	fmt.Printf("Initialized Siroq mediation %q (template=%s) in %s\n\n", res.Name, res.Template, res.Dir)
	fmt.Println("Created files:")
	for _, f := range res.CreatedFiles {
		fmt.Printf("  %s\n", f)
	}
	if len(res.SkillPaths) > 0 {
		fmt.Printf("\nAI skill scaffolded (ignored automatically during ZIP packaging): %s\n", strings.Join(res.SkillPaths, ", "))
	}

	fmt.Println("\nNext steps:")
	if res.Dir != "." {
		fmt.Printf("  cd %s\n", res.Dir)
	}
	fmt.Println("  siroq test .")
	if res.HasJS {
		fmt.Println("  node --test scripts/*.test.mjs")
	}
	for _, prop := range res.RequiredProperties {
		fmt.Printf("  siroq ctl config set --scope %s %s <value>\n", res.Name, prop)
	}
	for _, sec := range res.RequiredSecrets {
		fmt.Printf("  siroq ctl config set --scope %s --secret %s <secret>\n", res.Name, sec)
	}
	fmt.Println("  siroq ctl validate .")
	fmt.Println("  siroq ctl deploy --wait .")
	return nil
}

func runSkill(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		printSkillUsage()
		return nil
	}

	switch args[0] {
	case "install":
		fs := flag.NewFlagSet("skill install", flag.ContinueOnError)
		target := fs.String("target", scaffold.SkillTargetAgents, "Agent target (agents, claude, cursor, codex, antigravity, all)")
		global := fs.Bool("global", false, "Install into user home agent skills directory instead of project directory")
		dir := fs.String("dir", ".", "Project root directory (ignored when --global is set)")
		force := fs.Bool("force", false, "Overwrite existing SKILL.md")
		positional, err := parseInterspersedFlags(fs, args[1:])
		if err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil
			}
			return err
		}
		if len(positional) > 0 {
			return fmt.Errorf("unexpected arguments %v (usage: siroq skill install [--target agents|claude|cursor|codex|antigravity|all] [--global] [--dir .] [--force])", positional)
		}
		res, err := scaffold.InstallSkill(scaffold.SkillInstallOptions{
			Target: *target,
			Global: *global,
			Dir:    *dir,
			Force:  *force,
		})
		if err != nil {
			return err
		}
		fmt.Printf("Installed %s AI skill:\n", scaffold.SkillName)
		for _, p := range res.Written {
			fmt.Printf("  %s\n", p)
		}
		return nil

	case "export":
		fs := flag.NewFlagSet("skill export", flag.ContinueOnError)
		outPath := fs.String("out", "", "Write SKILL.md to file path instead of stdout")
		force := fs.Bool("force", false, "Overwrite output file if it already exists")
		positional, err := parseInterspersedFlags(fs, args[1:])
		if err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil
			}
			return err
		}
		if len(positional) > 0 {
			return fmt.Errorf("unexpected arguments %v (usage: siroq skill export [--out <path>] [--force])", positional)
		}
		content, err := scaffold.SkillContent()
		if err != nil {
			return err
		}
		if strings.TrimSpace(*outPath) == "" {
			_, err = os.Stdout.Write(content)
			return err
		}
		if !*force {
			if _, statErr := os.Stat(*outPath); statErr == nil {
				return fmt.Errorf("file %s already exists; pass --force to overwrite", *outPath)
			}
		}
		if err := os.MkdirAll(filepath.Dir(*outPath), 0o750); err != nil {
			return fmt.Errorf("creating directory for %s: %w", *outPath, err)
		}
		if err := os.WriteFile(*outPath, content, 0o644); err != nil { // #nosec G306 -- exported skill markdown.
			return fmt.Errorf("writing %s: %w", *outPath, err)
		}
		fmt.Printf("Exported %s skill to %s\n", scaffold.SkillName, *outPath)
		return nil

	case "targets":
		tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "TARGET\tPROJECT PATH\tGLOBAL PATH\tAGENT")
		for _, t := range scaffold.SkillTargets() {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", t.Name, t.LocalPath, t.GlobalPath, t.Description)
		}
		return tw.Flush()

	default:
		printSkillUsage()
		return fmt.Errorf("unknown skill subcommand %q", args[0])
	}
}

func printSkillUsage() {
	fmt.Print(`Usage:
  siroq skill <subcommand> [flags]

Subcommands:
  install [--target agents|claude|cursor|codex|antigravity|all] [--global] [--dir .] [--force]
          Install the embedded siroq-mediation AI skill (SKILL.md)
  export [--out <path>] [--force]
          Output the raw siroq-mediation SKILL.md to stdout or a file
  targets
          List supported AI agent targets and destination paths
`)
}

// parseInterspersedFlags parses flags from args even when positional arguments
// appear before flags (e.g. `siroq init my-orders --template timer`).
func parseInterspersedFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for i := 0; i < len(args); {
		if args[i] == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(args[i], "-") || args[i] == "-" {
			positional = append(positional, args[i])
			i++
			continue
		}
		if err := fs.Parse(args[i:]); err != nil {
			return nil, err
		}
		rest := fs.Args()
		consumed := len(args[i:]) - len(rest)
		if consumed > 0 && args[i+consumed-1] == "--" {
			positional = append(positional, rest...)
			break
		}
		i += consumed
	}
	return positional, nil
}

func printUsage() {
	fmt.Print(`Siroq — Enterprise Service Bus in Go (powered by GoCamel & NATS JetStream)

Usage:
  siroq <command> [flags]

Commands:
  start          Start all-in-one standalone server (embedded NATS + SQLite/Postgres + Control Plane + Web UI + Gateway + Auditor + Engine)
  control-plane  Start Control Plane API & Web Console connected to an external NATS server
  engine         Start stateless GoCamel execution engine connected to NATS
  gateway        Start standalone gRPC + HTTP fallback SDK Gateway connected to NATS
  auditor        Start standalone JetStream-to-Store audit consumer and retention purger
  init           Scaffold a new mediation project from a built-in template (with embedded AI skill)
  skill          Install or export the siroq-mediation AI agent skill (SKILL.md)
  test           Run local offline mediation tests (tests/*.yaml) with mocked endpoints & JS scripts
  ctl            CLI to manage mediations, rollbacks, config/secrets, API keys, audit history, DLQ, and replays
  version        Print version information
`)
}

func printCtlUsage() {
	fmt.Print(`Usage:
  siroq ctl [--url http://127.0.0.1:8080] <subcommand>

Subcommands:
  status                                  Show cluster, mediations, and live engines
  list                                    List registered mediations
  deploy [--wait] <dir-or-zip>            Deploy a mediation bundle (hot-reload)
  validate <dir-or-zip>                   Dry-run validate a bundle without deploying
  rollback --to-version <v> [--wait] <m>  Roll back a mediation to an earlier version
  versions <mediation>                    List stored versions of a mediation
  start <mediation>                       Start a stopped mediation
  stop <mediation>                        Stop a running mediation
  delete <mediation>                      Delete and unload a mediation
  config set [--scope s] [--secret] k v   Set a property or encrypted secret
  config list [--scope s]                 List configuration entries (secrets masked)
  audit list [filters]                    Query persisted audit exchanges
  audit get [--payload in|out] <id>       Inspect an audit exchange or its payload
  audit tail [filters]                    Follow live audit exchanges until Ctrl-C
  replay [flags] <exchange-id>            Replay an audited exchange onto an engine
  dlq list [--subject s] [--limit n]      List dead-lettered messages in SIROQ_DLQ
  dlq get <seq>                           Inspect a dead-lettered message
  dlq replay [flags] <seq>                Replay a dead-lettered message
  dlq replay-batch [flags]                Replay matching dead-lettered messages
  dlq delete <seq>                        Delete a dead-lettered message
  dlq purge [--subject s]                 Purge dead-lettered messages
  queue <streams|list|get|copy|move|delete> Inspect, copy, or move messages across JetStream queues
  apikey <create|list|revoke>             Manage SDK Gateway API keys
  login --username u --password p         Authenticate and store JWT locally
  users <list|create|delete>              Manage Control Plane RBAC users
  alerts <rules|events|add-rule|delete-rule> Manage native alerting rules & events
`)
}
