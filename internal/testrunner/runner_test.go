package testrunner

import (
	"context"
	"strings"
	"testing"

	"github.com/tranchida/siroq/internal/bundle"
)

func TestRunBundleWithJSScriptsAndMocks(t *testing.T) {
	b, err := bundle.PackFiles(map[string][]byte{
		"mediation.yaml": []byte(`apiVersion: siroq/v1
kind: Mediation
metadata:
  name: orders-logic
  version: 1.0.0
spec:
  targetGroup: default
  requiredProperties: ["vat.rate"]
  requiredSecrets: ["erp.token"]
`),
		"routes/main.yaml": []byte(`- route:
    id: process-order
    from:
      uri: "nats-js:siroq.msg.orders.in?durable=orders-worker"
      steps:
        - process:
            ref: "script:enrich"
        - to: "http://erp.internal/api/validate?timeout=5s"
        - choice:
            when:
              - simple: "${header.X-Order-Tier} == 'VIP'"
                steps:
                  - to: "nats-js:siroq.msg.orders.vip"
            otherwise:
              steps:
                - to: "nats-js:siroq.msg.orders.standard"
`),
		"scripts/enrich.js": []byte(`
export function process(exchange) {
  const order = exchange.json();
  if (!order.items || order.items.length === 0) {
    throw new Error("order must contain at least one item");
  }
  const vat = Number(exchange.prop("vat.rate") || 0.2);
  const totalHT = order.items.reduce((sum, i) => sum + i.qty * i.price, 0);
  order.totalHT = totalHT;
  order.totalTTC = Math.round(totalHT * (1 + vat) * 100) / 100;
  exchange.setHeader("X-Order-Tier", totalHT >= 1000 ? "VIP" : "STD");
  exchange.setJson(order);
}
`),
		"tests/orders.test.yaml": []byte(`props:
  vat.rate: "0.20"
secrets:
  erp.token: "test-secret"
mocks:
  "http://erp.internal/api/validate":
    status: 200
    headers:
      X-ERP-Approved: "true"
  "nats-js:siroq.msg.orders.vip": capture
  "nats-js:siroq.msg.orders.standard": capture
cases:
  - name: "VIP order routes to vip stream"
    route: process-order
    input:
      headers:
        X-Tenant: "acme"
      body: '{"items":[{"qty":2,"price":600}]}'
    expect:
      status: OK
      headers:
        X-Order-Tier: "VIP"
        X-ERP-Approved: "true"
      json:
        totalHT: 1200
        totalTTC: 1440
      outputs:
        - endpoint: "nats-js:siroq.msg.orders.vip"
          count: 1
          headers:
            X-Order-Tier: "VIP"
          json:
            totalTTC: 1440
        - endpoint: "nats-js:siroq.msg.orders.standard"
          count: 0

  - name: "Standard order routes to standard stream"
    route: process-order
    input:
      body: '{"items":[{"qty":1,"price":50}]}'
    expect:
      status: OK
      outputs:
        - endpoint: "nats-js:siroq.msg.orders.standard"
          count: 1
          json:
            totalHT: 50
            totalTTC: 60
        - endpoint: "nats-js:siroq.msg.orders.vip"
          count: 0

  - name: "Empty order fails cleanly"
    route: process-order
    input:
      body: '{"items":[]}'
    expect:
      status: ERROR
      errorContains: "at least one item"
      outputs:
        - endpoint: "nats-js:siroq.msg.orders.vip"
          count: 0
`),
	})
	if err != nil {
		t.Fatalf("PackFiles: %v", err)
	}

	report, err := RunBundle(context.Background(), b, RunOptions{})
	if err != nil {
		t.Fatalf("RunBundle: %v", err)
	}
	if !report.OK() || report.Passed != 3 || report.Failed != 0 {
		t.Fatalf("expected 3 passed / 0 failed, got passed=%d failed=%d suites=%+v", report.Passed, report.Failed, report.Suites)
	}
}

func TestRunBundleReportsAssertionFailure(t *testing.T) {
	b, err := bundle.PackFiles(map[string][]byte{
		"mediation.yaml": []byte("apiVersion: siroq/v1\nkind: Mediation\nmetadata:\n  name: fail-demo\n  version: 1.0.0\n"),
		"routes/main.yaml": []byte(`- route:
    id: r1
    from:
      uri: "direct:in"
      steps:
        - setHeader:
            name: "X-Result"
            constant: "actual"
`),
		"tests/fail.test.yaml": []byte(`cases:
  - name: "wrong expected header"
    route: r1
    input:
      body: "hi"
    expect:
      status: OK
      headers:
        X-Result: "expected"
`),
	})
	if err != nil {
		t.Fatal(err)
	}

	report, err := RunBundle(context.Background(), b, RunOptions{})
	if err != nil {
		t.Fatalf("RunBundle: %v", err)
	}
	if report.OK() || report.Failed != 1 {
		t.Fatalf("expected 1 failure, got %+v", report)
	}
	if len(report.Suites[0].Cases[0].Failures) == 0 || !strings.Contains(report.Suites[0].Cases[0].Failures[0], "X-Result") {
		t.Fatalf("unexpected failure messages: %v", report.Suites[0].Cases[0].Failures)
	}
}
