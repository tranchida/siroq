# Siroq

**Enterprise Service Bus in Go** powered by [GoCamel](https://github.com/tranchida/gocamel) and **NATS JetStream**.

Single multi-role binary (`siroq`):
- **Standalone (`siroq start`)**: embedded NATS JetStream + SQLite WAL (or PostgreSQL) + Control Plane REST API + embedded Web Console (`http://127.0.0.1:8080/ui/`) + embedded Auditor + local GoCamel Engine.
- **Distributed**: run `siroq control-plane`, `siroq engine`, and `siroq auditor` separately against an external NATS cluster and SQLite or PostgreSQL (`--db-driver postgres --dsn ...`).
- **CLI (`siroq ctl`)**: validate, deploy, hot-reload, rollback, start/stop mediations, manage properties/encrypted secrets, inspect audit logs, manage DLQ, and replay exchanges.
- **Embedded Web Console (`templ` + HTMX + SSE + Alpine.js + Tailwind CSS)**: built into the single Go binary via `//go:embed` with zero Node.js dependency at `go build` time — includes real-time SSE Dashboard, Mediations (SVG + `panzoom` route graph, CodeMirror 6 YAML editor with live dry-run validation, version diff & rollback), Audit Explorer (detail drawer, server-side input/output diff, `MessageHistory`, edit & replay), JetStream Queues/DLQ Inspector, Engines Fleet, and Config & Secrets management.

## Quick Start

```bash
# Build the binary
make build

# 1. Start Siroq in standalone all-in-one mode
./bin/siroq start

# 2. In another terminal, configure required properties/secrets
./bin/siroq ctl config set greeting.target "World"
./bin/siroq ctl config set --secret api.token "s3cr3t"

# 3. Validate and hot-deploy the sample mediation bundle
./bin/siroq ctl validate ./examples/hello-timer
./bin/siroq ctl deploy --wait ./examples/hello-timer

# 4. Inspect cluster, mediations, and live engines
./bin/siroq ctl status

# 5. Roll back to an earlier version
./bin/siroq ctl rollback --to-version 1.0.0 --wait hello-timer
```

## Phase 2: Audit, PII Masking, DLQ & Replay

- **Audit & PII Masking**: route executions capture input/output snapshots, `MessageHistory` steps, Claim-Check externalized payloads (`siroq_payloads`), and redact sensitive headers/JSONPath fields (`audit.maskHeaders`, `audit.maskJsonPaths`, resolved secrets).
- **Auditor & PostgreSQL**: run standalone with `./bin/siroq auditor --nats-url nats://... --db-driver postgres --dsn "postgres://..."` (monthly partitioned `audit_exchanges` & `audit_steps` with `DROP TABLE` TTL purge). Control plane supports `--db-driver postgres --dsn ... --data-dir ...`.
- **Audit / DLQ / Replay CLI**:

```bash
# Query, inspect, and tail audit exchanges
./bin/siroq ctl audit list --mediation orders --status DLQ
./bin/siroq ctl audit get --payload in <exchange-id>
./bin/siroq ctl audit tail --mediation orders

# Inspect and replay dead-lettered messages or audited exchanges
./bin/siroq ctl dlq list
./bin/siroq ctl dlq replay --header X-Valid=true --reason "fixed header" <seq>
./bin/siroq ctl replay --body '{"ok":true}' --replayed-by ops <exchange-id>
./bin/siroq ctl dlq purge --subject "siroq.dlq.orders.*"

# Copy or move messages across JetStream queues/streams
./bin/siroq ctl queue streams
./bin/siroq ctl queue copy --from-stream SIROQ_DLQ --to siroq.msg.orders.retry <seq>
./bin/siroq ctl queue move --from-stream SIROQ_DLQ --to siroq.msg.orders.in <seq>
```

## Phase 3: Embedded Web Console (`templ` + HTMX)

- **Single-Binary SSR UI (`http://127.0.0.1:8080/ui/`)**: server-rendered Go `templ` views + HTMX 2 + SSE + Alpine.js + Tailwind CSS embedded directly via `//go:embed` (zero Node.js dependency at `go build` time), featuring a default **Dark theme** with a persisted Light/Dark toggle.
- **Real-Time Dashboard (`/ui/`)**: live SSE KPIs (connected engines, active routes, audited exchanges, DLQ depth), fleet overview, JetStream stream stats, and live recent audit feed.
- **Mediations (`/ui/mediations`)**: server-rendered interactive SVG route graphs with `panzoom` & clickable node inspector, CodeMirror 6 YAML editor + embedded `scripts/*.js` editing, live dry-run validation, ZIP upload, version history, server-side version diff, and 1-click rollback.
- **Audit Explorer & Queues/DLQ (`/ui/audit`, `/ui/dlq`)**: filterable audit table, slide-over detail drawer with input/output diff and `MessageHistory`, surgical payload edit & replay, universal JetStream stream message inspector, and **Copy / Move** across queues (`SIROQ_MSG`, `SIROQ_DLQ`, `SIROQ_AUDIT`, `SIROQ_EVENTS`).
- **Engines Fleet & Config/Secrets (`/ui/engines`, `/ui/config`)**: live engine heartbeats with `LEADER`/`STANDBY` singleton badges, plus scoped properties and AES-256-GCM encrypted secrets management.

## Phase 4: gRPC SDK Gateway & Polyglot SDKs

- **Protobuf Contract**: `proto/siroq/v1/gateway.proto` + `proto/buf.yaml` / `proto/buf.gen.yaml` enforcing Siroq's canonical Envelope (`message_id` UUIDv7, `correlation_id`, `source`, `type`, `destination`, `content_type`, `timestamp`, `idempotency_key`, W3C `traceparent`/`tracestate`, `headers`, `body`, Claim-Check `payload_ref`).
- **Gateway Role**: embedded in `siroq start` (`--grpc-addr 127.0.0.1:9443` + HTTP fallback `/gateway/v1/publish` & `/gateway/v1/request`) or standalone via `./bin/siroq gateway --nats-url nats://... --grpc-addr :9443`.
- **Scoped SDK API Keys**: `./bin/siroq ctl apikey create --name erp --source erp-orders --publish "orders.>" --subscribe "orders.>"` (live-synced via NATS KV).
- **Polyglot SDKs (each with built-in Mock TestKit & CTK)**:
  - Go: `sdk/go` (`sdk/go/siroqtest`)
  - TypeScript: `sdk/ts` (`@siroq/sdk`, Zod + AsyncIterable)
  - Python: `sdk/python` (`siroq-client`, asyncio + sync + Pydantic v2)
  - Rust: `sdk/rust` (`siroq-client`, `tonic` + `tokio` + compile-time Type-State `EnvelopeBuilder`)
  - Java 21+: `sdk/java` (`io.siroq:siroq-client`, records + `@SiroqListener`)
- **Run full 5-language CTK & cross-language E2E**: `./scripts/run-ctk.sh` (or `make ctk`).

## Phase 5: Security (RBAC / OIDC), HA Leader Election, Observability & Alerting

- **Auth & 3-Role RBAC (`Admin` / `Operator` / `Viewer`)**:
  - Enable with `--auth-enabled` (or `SIROQ_AUTH_ENABLED=true`) and bootstrap an admin with `--admin-password` / `SIROQ_ADMIN_PASSWORD` (Argon2id hashing, HS256 JWT + `HttpOnly` cookies + CSRF protection, optional OIDC/SSO via `SIROQ_OIDC_ISSUER_URL` with group→role mapping).
  - Manage sessions and users via CLI: `siroq ctl login --username admin --password ...`, `siroq ctl users create|list|delete`, or via the embedded Web Console `/ui/login`.
- **Distributed HA & Singleton Leader Election**:
  - Polling / singleton mediations (`singleton: true` or `timer`, `cron`, `file`, `ftp`, `sftp`, `smb`, `mail`, `imap`, `pop3`, `sql`) coordinate via NATS KV `siroq_locks` with lease renewal and automatic failover (`LEADER` / `STANDBY` visible in `siroq ctl status` and Web UI).
- **Observability (Prometheus, OpenTelemetry, `slog`)**:
  - Prometheus `/metrics` exposed on `start`, `control-plane`, `gateway`, and optionally on `engine` / `auditor` via `--metrics-addr :9091` (`siroq_route_exchanges_total`, `siroq_route_duration_seconds`, `siroq_gateway_messages_total`, `siroq_audit_queue_depth`, `siroq_dlq_messages`, `siroq_engine_singleton_leader` + `gocamel` metrics).
  - OpenTelemetry OTLP/HTTP export via `--otlp-endpoint` / `OTEL_EXPORTER_OTLP_ENDPOINT` (with W3C `traceparent` propagation) and structured JSON logging via `--json-logs`.
- **Native Alerting Engine**:
  - Evaluates `dlq_depth`, `engine_offline`, `mediation_failed`, and `error_rate` rules with per-rule cooldown deduplication and dispatches to **Webhook**, **SMTP Mail**, **Telegram**, and **Webex** (`siroq ctl alerts rules|events|add-rule|delete-rule`).
- **Production Packaging (`deploy/`)**:
  - Distroless non-root image: `deploy/Containerfile`
  - Distributed 5-role stack (NATS JetStream + PostgreSQL 17 + Control Plane + 2 Engines + Gateway + Auditor): `docker compose -f deploy/docker-compose.yml up -d`
  - Kubernetes Kustomize manifests + Prometheus `ServiceMonitor`: `deploy/k8s/`

## Embedded JavaScript Business Logic (`goja`) & Local Testing (`siroq test`)

- **Dynamic JS Processors (no Siroq recompilation)**: place sandboxed ES module or CommonJS files under `scripts/*.js` inside your mediation bundle and reference them from YAML routes via `process: { ref: "script:enrich" }`. Scripts are compiled, validated on `siroq ctl validate`, hot-reloaded with the bundle ZIP, protected by a strict CPU timeout, and editable/diffable in the Web Console.
- **Offline Mediation Test Runner (`siroq test`)**: run end-to-end route tests locally (and in CI) without NATS or external infrastructure by declaring `tests/*.test.yaml` suites with endpoint mocks and JSON/header assertions:

```bash
# Run offline mediation integration tests (YAML + JS scripts + mocked endpoints)
./bin/siroq test ./examples/orders-js-logic

# Run pure JavaScript unit tests on the script directly
node --test ./examples/orders-js-logic/scripts/enrich.test.mjs
```

## Development

```bash
go test -race -count=1 ./...
go vet ./...
```
