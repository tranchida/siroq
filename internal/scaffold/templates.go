package scaffold

func templateFileMap(name string) map[string]string {
	switch name {
	case TemplateMinimal:
		return map[string]string{
			".gitignore":           gitignoreTemplate,
			"README.md":            minimalReadmeTemplate,
			"mediation.yaml":       minimalManifestTemplate,
			"routes/main.yaml":     minimalRouteTemplate,
			"tests/main.test.yaml": minimalTestTemplate,
		}
	case TemplateTimer:
		return map[string]string{
			".gitignore":           gitignoreTemplate,
			"README.md":            timerReadmeTemplate,
			"mediation.yaml":       timerManifestTemplate,
			"routes/main.yaml":     timerRouteTemplate,
			"tests/main.test.yaml": timerTestTemplate,
		}
	case TemplateHTTPBridge:
		return map[string]string{
			".gitignore":                  gitignoreTemplate,
			"README.md":                   httpBridgeReadmeTemplate,
			"mediation.yaml":              httpBridgeManifestTemplate,
			"routes/main.yaml":            httpBridgeRouteTemplate,
			"scripts/siroq.d.ts":          siroqDTSTemplate,
			"scripts/map_response.js":     httpBridgeScriptTemplate,
			"scripts/map_response.test.mjs": httpBridgeScriptTestTemplate,
			"tests/main.test.yaml":        httpBridgeTestTemplate,
		}
	default: // TemplateNATSJS
		return map[string]string{
			".gitignore":                gitignoreTemplate,
			"README.md":                 natsJSReadmeTemplate,
			"mediation.yaml":            natsJSManifestTemplate,
			"routes/main.yaml":          natsJSRouteTemplate,
			"scripts/siroq.d.ts":        siroqDTSTemplate,
			"scripts/transform.js":      natsJSScriptTemplate,
			"scripts/transform.test.mjs": natsJSScriptTestTemplate,
			"tests/main.test.yaml":      natsJSTestTemplate,
		}
	}
}

const gitignoreTemplate = `.DS_Store
*.zip
node_modules/
`

const siroqDTSTemplate = `/**
 * TypeScript / JSDoc definitions for Siroq embedded JavaScript processors (goja).
 * Keep ` + "`/// <reference path=\"./siroq.d.ts\" />`" + ` at the top of your script for IDE autocompletion.
 */
interface SiroqExchange {
  /** Current W3C / Siroq correlation ID (X-Siroq-Correlation-Id). */
  readonly correlationId: string;

  /** Returns the current message body as a UTF-8 string. */
  body(): string;

  /** Parses the current message body as JSON and returns the resulting value. */
  json<T = any>(): T;

  /** Sets the message body (objects are JSON-serialized automatically). */
  setBody(value: string | Record<string, any> | any[]): void;

  /** Serializes value as JSON into the body and sets Content-Type: application/json if absent. */
  setJson(value: any): void;

  /** Reads a message header by name, or null if absent. */
  header(name: string): string | null;

  /** Returns a shallow copy of all message headers. */
  headers(): Record<string, any>;

  /** Sets a message header. */
  setHeader(name: string, value: any): void;

  /** Removes a message header. */
  removeHeader(name: string): void;

  /** Reads an exchange-scoped property. */
  property(name: string): any;

  /** Sets an exchange-scoped property. */
  setProperty(name: string, value: any): void;

  /** Resolves a non-secret Siroq configuration property (mediation scope then global). */
  prop(key: string): string | null;

  /** Resolves a Siroq secret explicitly declared in mediation.yaml spec.requiredSecrets. */
  secret(key: string): string | null;

  /** Cleanly halts further route processing without raising an error. */
  stop(): void;

  /** Emits a structured log message attached to the mediation and script. */
  log(...args: any[]): void;
}
`

// ---------------------------------------------------------------------------
// Template 1: nats-js (default)
// ---------------------------------------------------------------------------

const natsJSManifestTemplate = `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: [[ .Name ]]
  version: 1.0.0
  description: [[ yamlQuote .Description ]]
spec:
  targetGroup: [[ .TargetGroup ]]
  requiredProperties:
    - env.name
  audit:
    level: ON_ERROR
    retentionDays: 30
    maskHeaders:
      - Authorization
`

const natsJSRouteTemplate = `- route:
    id: process-event
    from:
      uri: "nats-js:siroq.msg.[[ .Name ]].in?stream=SIROQ_MSG&durable=[[ .Name ]]-worker&maxDeliver=3&dlqSubject=siroq.dlq.[[ .Name ]].process-event&dlqStream=SIROQ_DLQ"
      steps:
        - process:
            ref: "script:transform"
        - choice:
            when:
              - simple: "${header.X-Priority} == 'HIGH'"
                steps:
                  - to: "nats-js:siroq.msg.[[ .Name ]].priority?stream=SIROQ_MSG"
            otherwise:
              steps:
                - to: "nats-js:siroq.msg.[[ .Name ]].out?stream=SIROQ_MSG"
`

const natsJSScriptTemplate = `/// <reference path="./siroq.d.ts" />

/**
 * Validates and enriches incoming JSON events before routing.
 *
 * @param {SiroqExchange} exchange
 */
export function process(exchange) {
  const payload = exchange.json();
  if (!payload || typeof payload.id !== "string" || payload.id.trim() === "") {
    throw new Error("payload must include a non-empty string 'id'");
  }

  const priority = String(payload.priority || "NORMAL").toUpperCase() === "HIGH"
    ? "HIGH"
    : "NORMAL";

  payload.priority = priority;
  payload.processedBy = "[[ .Name ]]";
  payload.env = exchange.prop("env.name") || "dev";

  exchange.setHeader("X-Priority", priority);
  exchange.setJson(payload);
}
`

const natsJSScriptTestTemplate = `import test from "node:test";
import assert from "node:assert/strict";
import { process } from "./transform.js";

function createMockExchange(body, { headers = {}, props = {}, secrets = {} } = {}) {
  let currentBody = typeof body === "string" ? body : JSON.stringify(body);
  const hdrs = { ...headers };
  const exProps = {};
  return {
    correlationId: "corr-unit-1",
    body: () => currentBody,
    json: () => JSON.parse(currentBody),
    setBody: (v) => { currentBody = typeof v === "string" ? v : JSON.stringify(v); },
    setJson: (v) => { currentBody = JSON.stringify(v); hdrs["Content-Type"] ??= "application/json"; },
    header: (k) => hdrs[k] ?? null,
    headers: () => ({ ...hdrs }),
    setHeader: (k, v) => { hdrs[k] = v; },
    removeHeader: (k) => { delete hdrs[k]; },
    property: (k) => exProps[k] ?? null,
    setProperty: (k, v) => { exProps[k] = v; },
    prop: (k) => props[k] ?? null,
    secret: (k) => secrets[k] ?? null,
    stop: () => {},
    log: () => {},
  };
}

test("transform enriches high-priority event", () => {
  const ex = createMockExchange(
    { id: "evt-1", priority: "high" },
    { props: { "env.name": "prod" } },
  );
  process(ex);
  assert.equal(ex.header("X-Priority"), "HIGH");
  assert.deepEqual(ex.json(), {
    id: "evt-1",
    priority: "HIGH",
    processedBy: "[[ .Name ]]",
    env: "prod",
  });
});

test("transform rejects payload without id", () => {
  const ex = createMockExchange({ priority: "NORMAL" });
  assert.throws(() => process(ex), /non-empty string 'id'/);
});
`

const natsJSTestTemplate = `props:
  env.name: "test"

mocks:
  "nats-js:siroq.msg.[[ .Name ]].priority": capture
  "nats-js:siroq.msg.[[ .Name ]].out": capture

cases:
  - name: "High-priority event routes to priority subject"
    route: process-event
    input:
      body: '{"id":"evt-100","priority":"HIGH"}'
    expect:
      status: OK
      headers:
        X-Priority: "HIGH"
      json:
        id: "evt-100"
        priority: "HIGH"
        processedBy: "[[ .Name ]]"
        env: "test"
      outputs:
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].priority"
          count: 1
          headers:
            X-Priority: "HIGH"
          json:
            processedBy: "[[ .Name ]]"
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].out"
          count: 0

  - name: "Normal event routes to standard output subject"
    route: process-event
    input:
      body: '{"id":"evt-101"}'
    expect:
      status: OK
      headers:
        X-Priority: "NORMAL"
      outputs:
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].out"
          count: 1
          json:
            id: "evt-101"
            priority: "NORMAL"
            env: "test"
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].priority"
          count: 0

  - name: "Missing id fails validation and sends nothing"
    route: process-event
    input:
      body: '{"priority":"HIGH"}'
    expect:
      status: ERROR
      errorContains: "non-empty string 'id'"
      outputs:
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].priority"
          count: 0
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].out"
          count: 0
`

const natsJSReadmeTemplate = `# [[ .Name ]]

[[ .Description ]]

## Local Development

` + "```bash" + `
# Run offline integration tests (routes + JS scripts + mocks)
siroq test .

# Run pure JavaScript unit tests
node --test scripts/*.test.mjs

# Set required properties on the Control Plane
siroq ctl config set --scope [[ .Name ]] env.name "dev"

# Validate and hot-deploy to Siroq
siroq ctl validate .
siroq ctl deploy --wait .
` + "```" + `
`

// ---------------------------------------------------------------------------
// Template 2: minimal
// ---------------------------------------------------------------------------

const minimalManifestTemplate = `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: [[ .Name ]]
  version: 1.0.0
  description: [[ yamlQuote .Description ]]
spec:
  targetGroup: [[ .TargetGroup ]]
  audit:
    level: ON_ERROR
    retentionDays: 30
`

const minimalRouteTemplate = `- route:
    id: forward-message
    from:
      uri: "nats-js:siroq.msg.[[ .Name ]].in?stream=SIROQ_MSG&durable=[[ .Name ]]-worker&maxDeliver=3&dlqSubject=siroq.dlq.[[ .Name ]].forward-message&dlqStream=SIROQ_DLQ"
      steps:
        - setHeader:
            name: "X-Processed-By"
            constant: "[[ .Name ]]"
        - to: "nats-js:siroq.msg.[[ .Name ]].out?stream=SIROQ_MSG"
`

const minimalTestTemplate = `mocks:
  "nats-js:siroq.msg.[[ .Name ]].out": capture

cases:
  - name: "Forwards message with X-Processed-By header"
    route: forward-message
    input:
      body: '{"hello":"siroq"}'
    expect:
      status: OK
      headers:
        X-Processed-By: "[[ .Name ]]"
      json:
        hello: "siroq"
      outputs:
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].out"
          count: 1
          headers:
            X-Processed-By: "[[ .Name ]]"
          json:
            hello: "siroq"
`

const minimalReadmeTemplate = `# [[ .Name ]]

[[ .Description ]]

## Local Development

` + "```bash" + `
# Run offline tests
siroq test .

# Validate and hot-deploy to Siroq
siroq ctl validate .
siroq ctl deploy --wait .
` + "```" + `
`

// ---------------------------------------------------------------------------
// Template 3: timer (polling singleton)
// ---------------------------------------------------------------------------

const timerManifestTemplate = `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: [[ .Name ]]
  version: 1.0.0
  description: [[ yamlQuote .Description ]]
spec:
  targetGroup: [[ .TargetGroup ]]
  singleton: true
  requiredProperties:
    - greeting.target
  audit:
    level: ON_ERROR
    retentionDays: 30
`

const timerRouteTemplate = `- route:
    id: scheduled-tick
    from:
      uri: "timer:[[ .Name ]]?period=10000"
      steps:
        - setBody:
            constant: "Hello {{prop:greeting.target}} from [[ .Name ]]!"
        - to: "direct:dispatch"

- route:
    id: dispatch-message
    from:
      uri: "direct:dispatch"
      steps:
        - setHeader:
            name: "X-Mediation"
            constant: "[[ .Name ]]"
        - to: "nats-js:siroq.msg.[[ .Name ]].events?stream=SIROQ_MSG"
`

const timerTestTemplate = `props:
  greeting.target: "Siroq"

mocks:
  "nats-js:siroq.msg.[[ .Name ]].events": capture

cases:
  - name: "Timer tick formats greeting and publishes event"
    route: scheduled-tick
    input:
      body: ""
    expect:
      status: OK
      headers:
        X-Mediation: "[[ .Name ]]"
      bodyEquals: "Hello Siroq from [[ .Name ]]!"
      outputs:
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].events"
          count: 1
          headers:
            X-Mediation: "[[ .Name ]]"
          bodyEquals: "Hello Siroq from [[ .Name ]]!"
`

const timerReadmeTemplate = `# [[ .Name ]]

[[ .Description ]]

This mediation runs as a **singleton** (` + "`spec.singleton: true`" + `): across multiple Siroq engines in group ` + "`[[ .TargetGroup ]]`" + `, only the elected ` + "`LEADER`" + ` executes the timer while peers remain on ` + "`STANDBY`" + ` with automatic failover.

## Local Development

` + "```bash" + `
# Run offline tests
siroq test .

# Configure required property
siroq ctl config set --scope [[ .Name ]] greeting.target "World"

# Validate and hot-deploy to Siroq
siroq ctl validate .
siroq ctl deploy --wait .
` + "```" + `
`

// ---------------------------------------------------------------------------
// Template 4: http-bridge
// ---------------------------------------------------------------------------

const httpBridgeManifestTemplate = `apiVersion: siroq/v1
kind: Mediation
metadata:
  name: [[ .Name ]]
  version: 1.0.0
  description: [[ yamlQuote .Description ]]
spec:
  targetGroup: [[ .TargetGroup ]]
  requiredProperties:
    - api.url
  requiredSecrets:
    - api.token
  audit:
    level: FULL
    retentionDays: 30
    maskHeaders:
      - Authorization
`

const httpBridgeRouteTemplate = `- route:
    id: call-external-api
    from:
      uri: "nats-js:siroq.msg.[[ .Name ]].in?stream=SIROQ_MSG&durable=[[ .Name ]]-worker&maxDeliver=3&dlqSubject=siroq.dlq.[[ .Name ]].call-external-api&dlqStream=SIROQ_DLQ"
      steps:
        - setHeader:
            name: "CamelHttpMethod"
            constant: "POST"
        - setHeader:
            name: "Content-Type"
            constant: "application/json"
        - setHeader:
            name: "Authorization"
            constant: "Bearer {{secret:api.token}}"
        - to: "{{prop:api.url}}"
        - removeHeader: "Authorization"
        - process:
            ref: "script:map_response"
        - to: "nats-js:siroq.msg.[[ .Name ]].out?stream=SIROQ_MSG"
`

const httpBridgeScriptTemplate = `/// <reference path="./siroq.d.ts" />

/**
 * Validates the upstream HTTP status and normalizes the JSON response.
 *
 * @param {SiroqExchange} exchange
 */
export function process(exchange) {
  const status = Number(exchange.header("CamelHttpResponseCode") || 200);
  if (status >= 400) {
    throw new Error("upstream API returned HTTP " + status);
  }

  const upstream = exchange.json();
  exchange.setHeader("X-Upstream-Status", String(status));
  exchange.setJson({
    mediation: "[[ .Name ]]",
    correlationId: exchange.correlationId,
    upstream,
  });
}
`

const httpBridgeScriptTestTemplate = `import test from "node:test";
import assert from "node:assert/strict";
import { process } from "./map_response.js";

function createMockExchange(body, { headers = {} } = {}) {
  let currentBody = typeof body === "string" ? body : JSON.stringify(body);
  const hdrs = { ...headers };
  return {
    correlationId: "corr-http-1",
    body: () => currentBody,
    json: () => JSON.parse(currentBody),
    setBody: (v) => { currentBody = typeof v === "string" ? v : JSON.stringify(v); },
    setJson: (v) => { currentBody = JSON.stringify(v); hdrs["Content-Type"] ??= "application/json"; },
    header: (k) => hdrs[k] ?? null,
    headers: () => ({ ...hdrs }),
    setHeader: (k, v) => { hdrs[k] = v; },
    removeHeader: (k) => { delete hdrs[k]; },
    property: () => null,
    setProperty: () => {},
    prop: () => null,
    secret: () => null,
    stop: () => {},
    log: () => {},
  };
}

test("map_response wraps 200 JSON payload", () => {
  const ex = createMockExchange(
    { accepted: true, externalId: "ext-42" },
    { headers: { CamelHttpResponseCode: "200" } },
  );
  process(ex);
  assert.equal(ex.header("X-Upstream-Status"), "200");
  assert.deepEqual(ex.json(), {
    mediation: "[[ .Name ]]",
    correlationId: "corr-http-1",
    upstream: { accepted: true, externalId: "ext-42" },
  });
});

test("map_response throws on HTTP 502", () => {
  const ex = createMockExchange(
    { error: "bad gateway" },
    { headers: { CamelHttpResponseCode: "502" } },
  );
  assert.throws(() => process(ex), /HTTP 502/);
});
`

const httpBridgeTestTemplate = `props:
  api.url: "https://api.example.com/v1/items"

secrets:
  api.token: "test-secret-token"

mocks:
  "https://api.example.com/v1/items":
    status: 200
    headers:
      Content-Type: "application/json"
    body: '{"accepted":true,"externalId":"ext-42"}'
  "nats-js:siroq.msg.[[ .Name ]].out": capture

cases:
  - name: "Calls external API with Bearer token and maps response"
    route: call-external-api
    input:
      body: '{"item":"widget","qty":3}'
    expect:
      status: OK
      headers:
        X-Upstream-Status: "200"
      json:
        mediation: "[[ .Name ]]"
        upstream:
          accepted: true
          externalId: "ext-42"
      outputs:
        - endpoint: "https://api.example.com/v1/items"
          count: 1
          headers:
            CamelHttpMethod: "POST"
            Authorization: "Bearer test-secret-token"
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].out"
          count: 1
          headers:
            X-Upstream-Status: "200"
          json:
            mediation: "[[ .Name ]]"
            upstream:
              externalId: "ext-42"

  - name: "Fails when upstream returns HTTP 502"
    route: call-external-api
    input:
      body: '{"item":"widget","qty":3}'
    mocks:
      "https://api.example.com/v1/items":
        status: 502
        body: '{"error":"bad gateway"}'
    expect:
      status: ERROR
      errorContains: "HTTP 502"
      outputs:
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].out"
          count: 0

  - name: "Fails on upstream transport error"
    route: call-external-api
    input:
      body: '{"item":"widget","qty":3}'
    mocks:
      "https://api.example.com/v1/items":
        error: "connection refused"
    expect:
      status: ERROR
      errorContains: "connection refused"
      outputs:
        - endpoint: "nats-js:siroq.msg.[[ .Name ]].out"
          count: 0
`

const httpBridgeReadmeTemplate = `# [[ .Name ]]

[[ .Description ]]

## Local Development

` + "```bash" + `
# Run offline integration tests (with mocked HTTP endpoint)
siroq test .

# Run pure JavaScript unit tests
node --test scripts/*.test.mjs

# Configure required property and encrypted secret
siroq ctl config set --scope [[ .Name ]] api.url "https://api.example.com/v1/items"
siroq ctl config set --scope [[ .Name ]] --secret api.token "your-secret-token"

# Validate and hot-deploy to Siroq
siroq ctl validate .
siroq ctl deploy --wait .
` + "```" + `
`
