package engine

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tranchida/gocamel"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/crypto"
)

type staticLookup map[string]broker.ConfigRecord

func (m staticLookup) Lookup(scope, key string) (broker.ConfigRecord, bool) {
	rec, ok := m[scope+":"+key]
	return rec, ok
}

func TestValidateAndExecuteBundleWithJSScript(t *testing.T) {
	keyHex, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	seal, err := crypto.NewSealFromString(keyHex)
	if err != nil {
		t.Fatal(err)
	}
	encSecret, err := seal.Encrypt("secret-token-99", "global:erp.token")
	if err != nil {
		t.Fatal(err)
	}

	lookup := staticLookup{
		"global:vat.rate":  {Scope: "global", Key: "vat.rate", ValueEnc: "0.20"},
		"global:erp.token": {Scope: "global", Key: "erp.token", ValueEnc: encSecret, IsSecret: true},
	}

	b, err := bundle.PackFiles(map[string][]byte{
		"mediation.yaml": []byte(`apiVersion: siroq/v1
kind: Mediation
metadata:
  name: orders-js
  version: 1.0.0
spec:
  targetGroup: default
  requiredProperties: ["vat.rate"]
  requiredSecrets: ["erp.token"]
`),
		"routes/main.yaml": []byte(`- route:
    id: enrich-order
    from:
      uri: "direct:orders-in"
      steps:
        - process:
            ref: "script:enrich"
        - to: "mock:orders-out"
`),
		"scripts/enrich.js": []byte(`
export function process(exchange) {
  const order = exchange.json();
  const vat = Number(exchange.prop("vat.rate"));
  const totalHT = order.items.reduce((acc, i) => acc + i.qty * i.price, 0);
  order.totalHT = totalHT;
  order.totalTTC = Math.round(totalHT * (1 + vat) * 100) / 100;
  exchange.setHeader("X-Order-Tier", totalHT >= 1000 ? "VIP" : "STD");
  exchange.setHeader("X-Has-Secret", exchange.secret("erp.token") === "secret-token-99" ? "yes" : "no");
  exchange.setJson(order);
}
`),
	})
	if err != nil {
		t.Fatalf("PackFiles() error = %v", err)
	}

	routes, err := ValidateBundle(b, lookup, seal, ComponentPolicy{})
	if err != nil {
		t.Fatalf("ValidateBundle() error = %v", err)
	}
	if len(routes) != 1 || routes[0] != "enrich-order" {
		t.Fatalf("routes = %v, want [enrich-order]", routes)
	}

	camelCtx, _, _, _, err := buildBundleContext(b, t.TempDir(), lookup, seal, ComponentPolicy{}, "eng-test", nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildBundleContext() error = %v", err)
	}
	if err := camelCtx.Start(); err != nil {
		t.Fatalf("camelCtx.Start() error = %v", err)
	}
	defer func() { _ = camelCtx.Stop() }()

	ex := gocamel.NewExchange(context.Background())
	ex.GetIn().SetBody(`{"items":[{"qty":2,"price":600}]}`)
	if err := camelCtx.GetRoutes()[0].Process(ex); err != nil {
		t.Fatalf("route.Process() error = %v", err)
	}

	if tier, _ := ex.GetIn().GetHeaderAsString("X-Order-Tier"); tier != "VIP" {
		t.Fatalf("X-Order-Tier = %q, want VIP", tier)
	}
	if hasSec, _ := ex.GetIn().GetHeaderAsString("X-Has-Secret"); hasSec != "yes" {
		t.Fatalf("X-Has-Secret = %q, want yes", hasSec)
	}
	bodyStr, _ := ex.GetIn().GetBodyAsString()
	var parsed map[string]any
	if err := json.Unmarshal([]byte(bodyStr), &parsed); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if parsed["totalTTC"] != float64(1440) {
		t.Fatalf("totalTTC = %v, want 1440", parsed["totalTTC"])
	}
}

func TestValidateBundleRejectsBadOrMissingScript(t *testing.T) {
	t.Run("missing referenced script processor", func(t *testing.T) {
		b, err := bundle.PackFiles(map[string][]byte{
			"mediation.yaml": []byte("apiVersion: siroq/v1\nkind: Mediation\nmetadata:\n  name: missing-script\n  version: 1.0.0\n"),
			"routes/main.yaml": []byte(`- route:
    id: r1
    from:
      uri: "direct:in"
      steps:
        - process:
            ref: "script:does-not-exist"
`),
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = ValidateBundle(b, nil, nil, ComponentPolicy{})
		if err == nil || !strings.Contains(err.Error(), "does-not-exist") {
			t.Fatalf("expected missing script validation error, got %v", err)
		}
	})

	t.Run("syntax error in bundle script", func(t *testing.T) {
		b, err := bundle.PackFiles(map[string][]byte{
			"mediation.yaml": []byte("apiVersion: siroq/v1\nkind: Mediation\nmetadata:\n  name: bad-syntax\n  version: 1.0.0\n"),
			"routes/main.yaml": []byte(`- route:
    id: r1
    from:
      uri: "direct:in"
      steps:
        - process:
            ref: "script:broken"
`),
			"scripts/broken.js": []byte(`export function process(exchange) { return {{{; }`),
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = ValidateBundle(b, nil, nil, ComponentPolicy{})
		if err == nil || !strings.Contains(err.Error(), "scripts/broken.js") {
			t.Fatalf("expected script compile error, got %v", err)
		}
	})
}
