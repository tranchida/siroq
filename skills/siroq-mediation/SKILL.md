---
name: siroq-mediation
description: Build, edit, test, validate, and deploy Siroq ESB mediation bundles (mediation.yaml, GoCamel YAML DSL routes, sandboxed goja JavaScript processors, and offline siroq test suites). Use when scaffolding or modifying a Siroq mediation, writing YAML routes or JS business logic, configuring properties/secrets/DLQ/audit masking, or debugging mediation tests.
---

# Siroq Mediation Development Guide

Siroq is an Enterprise Service Bus in Go powered by **GoCamel** (YAML DSL) and **NATS JetStream**. A mediation is a versioned directory (packed into a ZIP bundle on deploy) containing a manifest, YAML routes, optional sandboxed JavaScript processors, and offline test suites.

## 1. Bundle Layout & Packaging Rules

```text
<mediation-name>/
├── mediation.yaml          # Required manifest (apiVersion: siroq/v1, kind: Mediation)
├── routes/
│   └── main.yaml           # Required: one or more *.yaml / *.yml GoCamel route files
├── scripts/                # Optional: sandboxed ES module JS processors (goja)
│   ├── siroq.d.ts          # TypeScript/JSDoc typings for IDE autocompletion
│   ├── transform.js        # Runnable processor (export function process(exchange))
│   └── transform.test.mjs  # Pure Node unit tests (ignored by Siroq runtime)
├── tests/
│   └── main.test.yaml      # Offline integration tests executed by `siroq test`
├── schemas/                # Optional auxiliary resources (materialized in {{bundle.dir}})
├── templates/              # Optional templates (materialized in {{bundle.dir}})
└── .agents/                # Hidden dirs (.*) and node_modules/ are excluded from ZIP
```

**Hard packaging constraints** (`internal/bundle`):
- `metadata.name` and `spec.targetGroup` must match `^[a-z0-9][a-z0-9_-]{0,62}$`.
- Symlinks are forbidden inside bundles.
- Hidden files/directories (starting with `.`) and `node_modules/` are automatically skipped when packing a directory.
- Limits: max 256 files, 8 MiB per file, 32 MiB total archive/uncompressed size.
- `scripts/*.test.js`, `scripts/*.spec.js`, `scripts/*.test.mjs`, and `scripts/*.spec.mjs` are **never** loaded as route processors; keep pure JS unit tests there.

---

## 2. Manifest (`mediation.yaml`)

```yaml
apiVersion: siroq/v1
kind: Mediation
metadata:
  name: my-orders
  version: 1.0.0
  description: "Enriches and routes incoming order events"
spec:
  targetGroup: default       # Engine group; defaults to "default"
  singleton: false           # Set true to enforce single-leader execution via NATS KV lock
  requiredProperties:
    - vat.rate
  requiredSecrets:
    - api.token              # Required for both {{secret:api.token}} and exchange.secret("api.token")
  audit:
    level: ON_ERROR          # OFF | METADATA | ON_ERROR (default) | FULL
    maxPayloadBytes: 65536   # Optional inline threshold before Claim-Check externalization
    retentionDays: 30
    maskHeaders:
      - Authorization
      - X-Api-Key
    maskJsonPaths:
      - "$.customer.iban"
```

**Singleton leader election**: Siroq automatically treats a bundle as singleton (only one engine in `targetGroup` runs as `LEADER`, others stay `STANDBY` with automatic failover) if `spec.singleton: true` **or** any route `from:` uses a polling scheme: `timer`, `cron`, `file`, `ftp`, `ftps`, `sftp`, `smb`, `mail`, `imap`, `imaps`, `pop3`, `pop3s`, `sql`.

---

## 3. Properties, Secrets & Placeholders

In `routes/*.yaml`, Siroq expands these placeholders before compiling routes:
- `{{prop:key}}` — resolves non-secret configuration (`<mediationName>` scope first, then `global`).
- `{{secret:key}}` — decrypts an AES-256-GCM secret in memory and automatically scrubs its plaintext value from audit records and error messages.
- `{{bundle.dir}}` — expands to the bundle's extracted working directory on the engine (for reading `schemas/...` or `templates/...`).

**Important rules**:
- Never hardcode credentials or environment-specific URLs in `routes/*.yaml` or `scripts/*.js`.
- Always declare required config keys in `spec.requiredProperties` and `spec.requiredSecrets` so `siroq ctl validate` and engine startup fail fast when a key is missing.
- Any secret read from JS via `exchange.secret("key")` **must** be listed in `spec.requiredSecrets` (otherwise `exchange.secret()` returns `null`).

---

## 4. GoCamel YAML DSL Reference

Each file under `routes/*.yaml` is a YAML list of `- route:` (recommended, allows setting `id`) or `- from:` entries.

### Route-level keys
- `id` — explicit route identifier (always set this; required by `siroq test` when multiple routes exist and shown in Audit/UI/DLQ).
- `description` — human-readable description.
- `from` — mapping with `uri` (required), optional `parameters`, and `steps`.
- `messageHistory` — boolean (Siroq automatically enables MessageHistory on all routes).
- `errorHandler` — optional route-local Dead Letter Channel:
  ```yaml
  errorHandler:
    deadLetterChannel:
      deadLetterUri: "nats-js:siroq.dlq.my-orders.process-order?stream=SIROQ_DLQ"
      redeliveryPolicy:
        maximumRedeliveries: 3
        redeliveryDelay: 500
        backOffMultiplier: 2
      handled: true
  ```

> **Do NOT use** unsupported top-level Apache Camel YAML keys: `beans`, `routeConfiguration`, `routeTemplate`, `templatedRoute`, `rest`, `errorHandler` (top-level), `intercept`, or `onException` (top-level). Keep `errorHandler` and `onException` inside each `route:` or on `nats-js:` consumer parameters.

### Supported steps
| Category | Step keys |
|---|---|
| Endpoints | `to`, `toD`, `wireTap`, `enrich`, `pollEnrich` |
| Transformation | `setBody`, `transform`, `setHeader`, `setProperty`, `removeHeader`, `removeHeaders`, `removeProperty`, `removeProperties`, `marshal`, `unmarshal`, `claimCheck` |
| Logic & Routing | `process`, `choice` (`when` / `otherwise`), `filter`, `stop`, `split` (`tokenize`, `xpath`, `simple`), `aggregate`, `resequence`, `loop`, `multicast`, `loadBalance`, `pipeline`, `recipientList`, `routingSlip`, `dynamicRouter` |
| Reliability & Control | `doTry`, `circuitBreaker` (`onFallback`), `saga` (`actions` / `compensation`), `delay`, `throttle`, `sample`, `validate`, `idempotentConsumer`, `log` |

### Expressions, Aggregation & DataFormats
- Expressions accept `simple` or `constant`:
  - `simple: "${header.X-Order-Tier} == 'VIP'"`
  - `constant: "Hello World"`
  - Note: `${body}`, `${header.Name}`, `${headers.Name}`, `${exchangeProperty.Name}`, `${date:now:2006-01-02}` (Go time layout), `${base64:encode:body}`.
- Supported `marshal` / `unmarshal` data formats: `json`, `xml`, `csv`, `zip`, `tarGz`, `rss`.
- **`aggregate` built-ins**:
  - Built-in `aggregationStrategy` names: `groupedBody` (default, collects bodies into `[]any`), `groupedMessage` (collects `{"body", "headers"}` objects), `useLatest`, `useOriginal`, `stringConcat`.
  - Built-in `aggregationRepository` names in Siroq: `nats-kv` (persistent JetStream KV `siroq_aggregations`, isolated per mediation, auto-restores `completionTimeout` across restarts/failover, falls back to in-memory in `siroq test`) and `memory` (default).

### Available Connector Schemes
- **Built-in**: `direct`, `seda`, `chan`, `timer`, `http`, `https`, `template`, `sql`, `sql-stored`, `net`, `mock`, `validator` (`exec` is disabled by default unless engine runs with `--allow-exec`).
- **Batteries-included**: `nats`, `nats-js`, `file`, `cron`, `ftp`, `ftps`, `sftp`, `smb`, `mail`, `smtp`, `smtps`, `imap`, `imaps`, `pop3`, `pop3s`, `kafka`, `stomp`, `redis`, `grpc`, `mongodb`, `telegram`, `webex`, `anthropic`, `openai`, `ollama`, `jev`.

### Siroq JetStream & HTTP Conventions
- **JetStream Streams**:
  - `SIROQ_MSG` captures `siroq.msg.>` (application & mediation business messages).
  - `SIROQ_DLQ` captures `siroq.dlq.>` (dead-lettered messages).
- **Recommended `nats-js` consumer URI**:
  ```yaml
  uri: "nats-js:siroq.msg.<mediation>.in?stream=SIROQ_MSG&durable=<mediation>-worker&maxDeliver=3&dlqSubject=siroq.dlq.<mediation>.<route-id>&dlqStream=SIROQ_DLQ"
  ```
  - **Pitfall**: `dlqSubject` **requires** `maxDeliver > 0` and cannot contain wildcards (`*`, `>`).
  - Siroq automatically binds the engine's NATS connection to `nats:` and `nats-js:` endpoints—do not embed broker URLs in `nats-js:` URIs unless connecting to an external cluster.
- **HTTP/HTTPS producer (`to: "https://..."` or `to: "{{prop:api.url}}"`)**:
  - Defaults to HTTP `POST`. Override the method with header `CamelHttpMethod` (e.g. `GET`, `PUT`, `DELETE`).
  - Set outbound auth with `setHeader: { name: "Authorization", constant: "Bearer {{secret:api.token}}" }` and add `Authorization` to `spec.audit.maskHeaders`.
  - Response status code is written to header `CamelHttpResponseCode`.

---

## 5. Embedded JavaScript Processors (`scripts/*.js`)

Keep YAML routes declarative and put non-trivial mapping, validation, or branching calculations into `scripts/*.js` executed by Siroq's pooled **goja** runtime.

### Binding convention
A file `scripts/enrich.js` is bound in the route registry under:
- `script:enrich` (preferred short alias when filename stem is unique)
- `script:enrich.js`
- `script:scripts/enrich.js`
- For nested scripts `scripts/orders/enrich.js`: `script:orders/enrich`

Invoke from YAML:
```yaml
- process:
    ref: "script:enrich"
```

### Authoring rules & Sandbox limits
- Always add `/// <reference path="./siroq.d.ts" />` at line 1 for editor autocompletion and type-checking.
- Export `export function process(exchange) { ... }` (Siroq normalizes ESM exports for goja while keeping the file natively runnable under `node --test`).
- **Pure synchronous JS only**: 2-second CPU timeout per invocation; no `fs`, `net`, `fetch`, `setTimeout`, `require`, or Node built-ins. Use YAML route steps (`to:`, `enrich:`) for network/IO calls.
- Throw `new Error("...")` to fail the exchange (routes to DLQ / error handler and fails `siroq test` unless `expect.status: ERROR`).
- Call `exchange.stop()` to halt further route processing cleanly without error (`expect.status: STOPPED`).

### `SiroqExchange` API
| Method / Property | Description |
|---|---|
| `exchange.correlationId` | Read-only W3C / Siroq correlation ID (`X-Siroq-Correlation-Id`). |
| `exchange.body()` | Returns current message body as UTF-8 string. |
| `exchange.json()` | Parses current body as JSON (throws `TypeError` if empty/invalid). |
| `exchange.setBody(v)` | Sets message body (objects/arrays are JSON-marshaled). |
| `exchange.setJson(v)` | Marshals `v` as JSON into body and sets `Content-Type: application/json` if absent. |
| `exchange.header(name)` | Returns header value or `null`. |
| `exchange.headers()` | Returns shallow copy of all headers. |
| `exchange.setHeader(name, v)` | Sets a message header. |
| `exchange.removeHeader(name)` | Removes a message header. |
| `exchange.property(name)` | Reads an exchange-scoped property or `null`. |
| `exchange.setProperty(name, v)` | Sets an exchange-scoped property. |
| `exchange.prop(key)` | Resolves a non-secret Siroq config property (`<mediation>` then `global`) or `null`. |
| `exchange.secret(key)` | Resolves a secret declared in `spec.requiredSecrets` or `null`. |
| `exchange.stop()` | Stops route execution cleanly (`STOPPED`). |
| `exchange.log(...args)` | Emits structured info log (`console.log/info/warn/error` also work). |

---

## 6. Offline Testing (`siroq test` & `node --test`)

Write integration tests in `tests/*.test.yaml` so routes and scripts run offline in milliseconds without NATS or databases.

```yaml
props:
  api.url: "https://api.example.com/v1/items"
secrets:
  api.token: "test-token"

mocks:
  "https://api.example.com/v1/items":
    status: 200
    headers:
      Content-Type: "application/json"
    body: '{"accepted":true,"id":"ext-1"}'
  "nats-js:siroq.msg.my-orders.out": capture

cases:
  - name: "Valid payload enriches and publishes to output"
    route: process-order       # Required when bundle has >1 route
    input:
      headers:
        X-Source: "web"
      properties:
        traceFlag: true
      body: '{"id":"ord-1","amount":150}'
    mocks:                     # Optional per-case mock overrides (e.g. error injection)
      "https://api.example.com/v1/items":
        error: "upstream timeout"
    expect:
      status: OK               # OK (default) | ERROR | STOPPED
      errorContains: ""        # Substring assertion on error when status: ERROR
      headers:
        X-Status: "PROCESSED"
      bodyEquals: ""           # Exact body string match (omit if unused)
      bodyContains: ""         # Substring match on final body
      json:                    # Recursive subset match on JSON body
        accepted: true
      outputs:
        - endpoint: "nats-js:siroq.msg.my-orders.out"
          count: 1
          headers:
            X-Status: "PROCESSED"
          json:
            id: "ext-1"
```

**How `siroq test` works**:
- Resolves `{{prop:...}}` and `{{secret:...}}` from suite `props:` and `secrets:` first, then rewrites non-in-memory `from:` URIs to `direct:` and mocked outbound `to`/`toD`/`wireTap`/`enrich`/`pollEnrich`/`deadLetterUri` endpoints to an in-memory mock (`siroqmock`).
- Mock keys match either the full resolved URI or its base URI before `?` (so `"nats-js:siroq.msg.foo.out"` matches `"nats-js:siroq.msg.foo.out?stream=SIROQ_MSG"`).
- Always assert `count: 0` on non-taken branches to verify routing exclusivity.
- Add pure unit tests in `scripts/<name>.test.mjs` and run `node --test scripts/*.test.mjs` for fast JS logic coverage.

---

## 7. Standard Developer Workflow

```bash
# 1. Scaffold a new mediation (templates: nats-js, minimal, timer, http-bridge)
siroq init my-orders --template nats-js
cd my-orders

# 2. Run offline integration tests & JS unit tests after every change
siroq test .
node --test scripts/*.test.mjs

# 3. Configure required properties and encrypted secrets on the target Siroq Control Plane
siroq ctl config set --scope my-orders vat.rate "0.20"
siroq ctl config set --scope my-orders --secret api.token "s3cr3t"

# 4. Dry-run validate against the Control Plane, then hot-deploy
siroq ctl validate .
siroq ctl deploy --wait .

# 5. Observe live execution, audit trail, DLQ, or roll back
siroq ctl status
siroq ctl audit tail --mediation my-orders
siroq ctl dlq list --subject "siroq.dlq.my-orders.*"
siroq ctl rollback --to-version 1.0.0 --wait my-orders
```

---

## 8. Pre-Delivery Checklist

Before finishing any mediation task:
1. Verify `mediation.yaml` has a valid `name`, bumped `version` (if updating an existing deployment), accurate `requiredProperties`/`requiredSecrets`, and PII `audit.maskHeaders`/`maskJsonPaths`.
2. Ensure every route has an explicit `id` and proper DLQ wiring (`maxDeliver > 0` + `dlqSubject` + `dlqStream=SIROQ_DLQ` on `nats-js:` consumers).
3. Keep business logic in `scripts/*.js` with `/// <reference path="./siroq.d.ts" />` and clean error messages.
4. Run `siroq test .` (and `node --test scripts/*.test.mjs` when JS scripts exist) and confirm **0 failures** covering happy paths, branch routing, and error cases.
