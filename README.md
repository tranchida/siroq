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
```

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

## Development

```bash
go test -race -count=1 ./...
go vet ./...
```
