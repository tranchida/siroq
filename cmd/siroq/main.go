package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/tranchida/siroq/internal/app"
	"github.com/tranchida/siroq/internal/audit"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/ctl"
	"github.com/tranchida/siroq/internal/engine"
	"github.com/tranchida/siroq/internal/replay"
	"github.com/tranchida/siroq/internal/store"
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
	if err := fs.Parse(args); err != nil {
		return err
	}

	mode, err := parseAuditMode(*auditMode)
	if err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rt, err := app.StartAllInOne(ctx, app.AllInOneConfig{
		HTTPAddr:              *httpAddr,
		GRPCAddr:              *grpcAddr,
		GatewayAllowAnonymous: allowAnon,
		DataDir:               *dataDir,
		DBDriver:      *dbDriver,
		DBDSN:         *dsn,
		NATSHost:      *natsHost,
		NATSPort:      *natsPort,
		Group:         *group,
		EngineID:      *engineID,
		AllowExec:     *allowExec,
		Disabled:      splitCSV(*disabled),
		AuditMode:     mode,
		RetentionDays: *retentionDays,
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

func runControlPlane(args []string) error {
	fs := flag.NewFlagSet("control-plane", flag.ContinueOnError)
	httpAddr := fs.String("http-addr", "127.0.0.1:8080", "HTTP listen address")
	natsURL := fs.String("nats-url", "nats://127.0.0.1:4222", "External NATS server URL")
	dbDriver := fs.String("db-driver", "sqlite", "Database driver (sqlite or postgres)")
	dsn := fs.String("dsn", "", "Database DSN (PostgreSQL connection string or SQLite path)")
	dbPath := fs.String("db", "data/siroq.db", "SQLite database path (alias for --dsn when --db-driver=sqlite)")
	dataDir := fs.String("data-dir", "", "Local data directory for master.key fallback")
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rt, err := app.StartControlPlane(ctx, app.ControlPlaneConfig{
		HTTPAddr: *httpAddr,
		NATSURL:  *natsURL,
		DBDriver: *dbDriver,
		DBDSN:    *dsn,
		DBPath:   *dbPath,
		DataDir:  *dataDir,
		Logger:   logger,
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
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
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
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rt, err := app.StartEngine(
		ctx,
		*natsURL,
		*group,
		*engineID,
		os.Getenv("SIROQ_MASTER_KEY"),
		engine.ComponentPolicy{AllowExec: *allowExec, Disabled: splitCSV(*disabled)},
		logger,
	)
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
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) == 0 {
		printCtlUsage()
		return nil
	}

	client := ctl.NewClient(*baseURL)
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
				parts = append(parts, fmt.Sprintf("%s@%s(%s)", m.Name, m.Version, m.State))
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

	case "apikey":
		return runAPIKeyCtl(ctx, client, rest[1:])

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
	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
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
`)
}
