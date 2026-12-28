# Siroq

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**Enterprise Service Bus in Go** powered by [GoCamel](https://github.com/tranchida/gocamel) and **NATS JetStream**.

Website: [siroq.tranchida.cloud](https://siroq.tranchida.cloud)

Siroq consolidates routing, messaging durability, dynamic business logic, audit/replay, polyglot client SDKs, and an embedded real-time Web Console into a **single static Go binary** (`siroq`). Run it standalone on a laptop or edge host with zero external infrastructure, or split it into dedicated roles across Docker and Kubernetes.

## Overview

- **Multi-role single binary**:
  - `siroq start` — all-in-one standalone mode (embedded NATS JetStream + SQLite WAL or PostgreSQL + Control Plane + Web Console + gRPC Gateway + Auditor + Engine).
  - `siroq control-plane` — REST API, Web Console, RBAC/OIDC, alerting engine, and configuration sync.
  - `siroq engine` — stateless GoCamel execution node with hot-reload, rollback, and NATS KV singleton leader election.
  - `siroq gateway` — gRPC + HTTP/JSON SDK Gateway with strict envelope validation, scoped API keys, mTLS, and Claim-Check.
  - `siroq auditor` — durable JetStream-to-SQL batch writer and TTL retention purger.
  - `siroq init` — scaffold a new mediation project from a built-in template (`nats-js`, `minimal`, `timer`, `http-bridge`) with an embedded AI agent skill.
  - `siroq skill` — install or export the `siroq-mediation` AI agent skill (`SKILL.md` for Antigravity, Claude Code, Codex, Cursor).
  - `siroq test` — offline local mediation test runner with mocked endpoints and JSON/header assertions.
  - `siroq ctl` — operational CLI for deployments, config/secrets, users, API keys, audit, DLQ, queue transfers, and alerts.

## Quick Start

```bash
# Build the single binary (no Node.js required)
make build

# 1. Start Siroq in standalone all-in-one mode (Console at http://127.0.0.1:8080/ui/)
./bin/siroq start

# 2. Configure properties and AES-256-GCM encrypted secrets
./bin/siroq ctl config set greeting.target "World"
./bin/siroq ctl config set --secret api.token "s3cr3t"

# 3. Validate and hot-deploy a mediation bundle
./bin/siroq ctl validate ./examples/hello-timer
./bin/siroq ctl deploy --wait ./examples/hello-timer

# 4. Inspect cluster health, mediations, and live engines
./bin/siroq ctl status

# 5. Roll back to an earlier version without restarting
./bin/siroq ctl rollback --to-version 1.0.0 --wait hello-timer
```

## Mediations: YAML Routes, Embedded JS & Offline Testing

A mediation is a versioned ZIP bundle containing `mediation.yaml`, `routes/*.yaml`, optional `scripts/*.js` processors, and optional `tests/*.test.yaml` suites.

- **GoCamel YAML DSL & 15+ connectors**: route across NATS JetStream, HTTP, gRPC, Kafka, STOMP, SFTP, FTP, SMB, File, Mail, Redis, MongoDB, Cron, Telegram, and Webex (`exec:` is disabled by default unless `--allow-exec` is set).
- **Dynamic JavaScript business logic (`goja`)**: place sandboxed ES module (`export function process(exchange)`) or CommonJS files under `scripts/` and invoke them from YAML routes via `process: { ref: "script:enrich" }`. Scripts are compiled and validated on `siroq ctl validate`, hot-reloaded with the bundle without recompiling Siroq, isolated with strict CPU timeouts (no OS/FS access), and editable/diffable in the Web Console.
- **Project scaffolding & AI Agent Skill (`siroq init` & `siroq skill`)**: bootstrap a ready-to-test mediation bundle from built-in templates (`nats-js` default, `minimal`, `timer`, `http-bridge`). By default `siroq init` also scaffolds `.agents/skills/siroq-mediation/SKILL.md` (automatically ignored when packing the deployment ZIP; pass `--no-skill` to omit), and the standalone skill is versioned under `skills/siroq-mediation/SKILL.md`.
- **Offline mediation testing (`siroq test`)**: execute YAML routes, JS scripts, and mocked external endpoints locally or in CI in milliseconds without NATS or Postgres.

```bash
# Scaffold a new mediation bundle (templates: nats-js, minimal, timer, http-bridge)
./bin/siroq init my-orders
./bin/siroq init payments-bridge --template http-bridge
./bin/siroq init --list-templates

# Install or export the siroq-mediation AI skill for your coding agent
./bin/siroq skill install --target all
./bin/siroq skill install --target antigravity --global
./bin/siroq skill export --out SKILL.md

# Run offline integration tests on the sample YAML + JS bundle
./bin/siroq test ./examples/orders-js-logic

# Run pure JavaScript unit tests on the script directly
node --test ./examples/orders-js-logic/scripts/enrich.test.mjs
```

## Embedded Web Console

Served directly from the Go binary at `http://127.0.0.1:8080/ui/` (`templ` + HTMX 2 + SSE + Alpine.js + Tailwind CSS via `//go:embed`, zero Node.js at build or runtime), featuring a default **Dark theme** with a persisted Light/Dark toggle:

- **Dashboard (`/ui/`)**: live SSE KPIs (connected engines, active routes, audited exchanges, DLQ depth), engine fleet, JetStream streams, and real-time audit feed.
- **Mediations (`/ui/mediations`)**: interactive SVG route graphs with `panzoom` and node inspector, CodeMirror 6 YAML editor, embedded `scripts/*.js` editor, live dry-run validation, ZIP upload, version history, server-side version diff, and 1-click rollback.
- **Audit & Replay (`/ui/audit`)**: filterable audit explorer, slide-over detail drawer, server-side input/output diff, `MessageHistory`, and surgical payload edit & replay.
- **Queues & DLQ (`/ui/dlq`)**: universal JetStream stream inspector (`SIROQ_MSG`, `SIROQ_DLQ`, `SIROQ_AUDIT`, `SIROQ_EVENTS`) with single/batch DLQ replay, purge, delete, and **Copy / Move** of messages between queues.
- **Engines & Config (`/ui/engines`, `/ui/config`)**: live fleet heartbeats with `LEADER`/`STANDBY` singleton badges, scoped properties, and masked AES-256-GCM encrypted secrets.

## Audit, DLQ, Replay & Queue Operations

- **Audit & PII Masking**: captures input/output snapshots, `MessageHistory` steps, and externalizes large payloads to NATS Object Store (`siroq_payloads` Claim-Check), while redacting configured headers (`audit.maskHeaders`), JSONPath fields (`audit.maskJsonPaths`), and resolved secrets.
- **Storage Backends**: SQLite WAL for standalone/edge deployments, or PostgreSQL (`--db-driver postgres --dsn ...`) with monthly partitioned `audit_exchanges` & `audit_steps` tables and fast `DROP TABLE` TTL purge.
- **CLI Operations**:

```bash
# Query, inspect, and tail audit exchanges
./bin/siroq ctl audit list --mediation orders --status DLQ
./bin/siroq ctl audit get --payload in <exchange-id>
./bin/siroq ctl audit tail --mediation orders

# Replay audited exchanges or dead-lettered messages
./bin/siroq ctl dlq list
./bin/siroq ctl dlq replay --header X-Valid=true --reason "fixed header" <seq>
./bin/siroq ctl replay --body '{"ok":true}' --replayed-by ops <exchange-id>
./bin/siroq ctl dlq purge --subject "siroq.dlq.orders.*"

# Inspect, copy, or move messages across JetStream queues/streams
./bin/siroq ctl queue streams
./bin/siroq ctl queue copy --from-stream SIROQ_DLQ --to siroq.msg.orders.retry <seq>
./bin/siroq ctl queue move --from-stream SIROQ_DLQ --to siroq.msg.orders.in <seq>
```

## gRPC SDK Gateway & Polyglot SDKs

Applications connect through the Siroq gRPC Gateway (`--grpc-addr :9443`, plus HTTP/JSON fallback `/gateway/v1/publish` & `/gateway/v1/request`) using a strict canonical Envelope (`proto/siroq/v1/gateway.proto`): `message_id` (UUIDv7), `correlation_id`, `source`, `type`, `destination`, `content_type`, `timestamp`, `idempotency_key`, W3C `traceparent`/`tracestate`, `headers`, `body`, and Claim-Check `payload_ref`.

- **Scoped SDK API Keys & mTLS**: live-synced via NATS KV with per-source and per-destination publish/subscribe ACLs:
  ```bash
  ./bin/siroq ctl apikey create --name erp --source erp-orders --publish "orders.>" --subscribe "orders.>"
  ```
- **5 Official SDKs** (each with an in-memory Mock TestKit and verified by a shared Compatibility Test Kit):
  - **Go**: `sdk/go` (`sdk/go/siroqtest`)
  - **TypeScript**: `sdk/ts` (`@siroq/sdk`, Zod + `AsyncIterable`)
  - **Python**: `sdk/python` (`siroq-client`, `asyncio` + sync + Pydantic v2)
  - **Rust**: `sdk/rust` (`siroq-client`, `tonic` + `tokio` + compile-time type-state `EnvelopeBuilder`)
  - **Java 21+**: `sdk/java` (`io.siroq:siroq-client`, records + `@SiroqListener`)
- **Run the 5-language CTK & cross-language E2E suite**: `./scripts/run-ctk.sh` (or `make ctk`).

## Security, High Availability & Observability

- **Authentication, OIDC/SSO & 3-Role RBAC (`Admin` / `Operator` / `Viewer`)**:
  - Enable with `--auth-enabled` (or `SIROQ_AUTH_ENABLED=true`) and bootstrap an initial admin via `--admin-password` / `SIROQ_ADMIN_PASSWORD` (Argon2id password hashing, HS256 JWT + `HttpOnly` cookies + CSRF protection, optional OIDC/SSO via `SIROQ_OIDC_ISSUER_URL` with group-to-role mapping).
  - Manage sessions and users via `siroq ctl login`, `siroq ctl users <list|create|delete>`, or `/ui/login`.
- **High Availability & Singleton Leader Election**:
  - Polling and singleton mediations (`singleton: true` or `timer`, `cron`, `file`, `ftp`, `sftp`, `smb`, `mail`, `imap`, `pop3`, `sql`) coordinate via NATS KV `siroq_locks` with automatic lease renewal and failover across multiple engines (`LEADER` / `STANDBY`).
- **Prometheus, OpenTelemetry & Structured Logs**:
  - Prometheus `/metrics` on Control Plane, Gateway, and optionally Engine/Auditor (`--metrics-addr :9091`) exposing `siroq_route_exchanges_total`, `siroq_route_duration_seconds`, `siroq_gateway_messages_total`, `siroq_audit_queue_depth`, `siroq_dlq_messages`, `siroq_engine_singleton_leader`, plus GoCamel metrics.
  - OpenTelemetry OTLP/HTTP export via `--otlp-endpoint` / `OTEL_EXPORTER_OTLP_ENDPOINT` with W3C `traceparent` extraction, and JSON structured logging via `--json-logs`.
- **Native Alerting Engine**:
  - Evaluates `dlq_depth`, `engine_offline`, `mediation_failed`, and `error_rate` rules with per-rule cooldown deduplication, dispatching to **Webhook**, **SMTP Mail**, **Telegram**, and **Webex** (`siroq ctl alerts <rules|events|add-rule|delete-rule>`).

## Deployment

- **Distroless container image**: `deploy/Containerfile` (multi-stage static build, `CGO_ENABLED=0`, `USER nonroot:nonroot`).
- **Distributed Docker Compose stack** (NATS JetStream + PostgreSQL 17 + Control Plane + 2 HA Engines + Gateway + Auditor):
  ```bash
  docker compose -f deploy/docker-compose.yml up -d
  ```
- **Kubernetes (Kustomize + Prometheus `ServiceMonitor`)**:
  ```bash
  kubectl apply -k deploy/k8s/
  ```

## Development

```bash
go test -race -count=1 ./...
go vet ./...
make build
```

## License

Siroq is licensed under the [Apache License 2.0](LICENSE). See [SECURITY.md](SECURITY.md) for responsible vulnerability reporting.
