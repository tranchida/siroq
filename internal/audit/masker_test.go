package audit

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tranchida/siroq/internal/bundle"
)

func TestMaskerHeadersAndSecrets(t *testing.T) {
	t.Parallel()

	cfg := bundle.AuditConfig{
		MaskHeaders: []string{"X-Custom-Token", "  X-Secret-Header  "},
	}
	secrets := []string{
		"abc",               // len < 4: ignored
		"super",             // shorter prefix
		"supersecretvalue",  // longest match first
		"dbpass123",
	}

	m, err := NewMasker(cfg, secrets)
	if err != nil {
		t.Fatalf("NewMasker() error = %v", err)
	}

	in := map[string]string{
		"Authorization":       "Bearer tok",
		"proxy-authorization": "Basic xyz",
		"COOKIE":              "session=1",
		"Set-Cookie":          "sid=2",
		"x-api-key":           "key123",
		"x-custom-token":      "tok",
		"X-Secret-Header":     "sec",
		"X-Trace":             "using supersecretvalue and dbpass123 and super and abc",
	}

	got := m.MaskHeaders(in)
	for _, k := range []string{
		"Authorization", "proxy-authorization", "COOKIE",
		"Set-Cookie", "x-api-key", "x-custom-token", "X-Secret-Header",
	} {
		if got[k] != RedactedValue {
			t.Fatalf("header %q = %q, want %q", k, got[k], RedactedValue)
		}
	}

	wantTrace := "using [REDACTED] and [REDACTED] and [REDACTED] and abc"
	if got["X-Trace"] != wantTrace {
		t.Fatalf("X-Trace = %q, want %q", got["X-Trace"], wantTrace)
	}

	// Ensure original map was not mutated.
	if in["Authorization"] != "Bearer tok" {
		t.Fatal("MaskHeaders mutated input map")
	}

	// Ensure ScrubString matches longest secret first without re-scanning [REDACTED].
	if s := m.ScrubString("token=supersecretvalue"); s != "token=[REDACTED]" {
		t.Fatalf("ScrubString() = %q, want %q", s, "token=[REDACTED]")
	}
	if s := m.ScrubString("short=abc"); s != "short=abc" {
		t.Fatalf("ScrubString(short) = %q, want %q", s, "short=abc")
	}
}

func TestMaskerPayloadJSONPathAndPrecision(t *testing.T) {
	t.Parallel()

	cfg := bundle.AuditConfig{
		MaskJSONPaths: []string{
			"$.customer.ssn",
			"$.items[*].cardNumber",
			"$.arr[0].pin",
			"$..secret",
			"$..nested[*].token",
			"$.meta['api.key']",
		},
	}

	m, err := NewMasker(cfg, nil)
	if err != nil {
		t.Fatalf("NewMasker() error = %v", err)
	}

	input := []byte(`{
		"orderId": 9007199254740993,
		"customer": {"name": "Alice", "ssn": "123-45-6789"},
		"items": [
			{"sku": "A", "cardNumber": "4111-1111"},
			{"sku": "B", "cardNumber": "4222-2222"}
		],
		"arr": [
			{"pin": "9999", "label": "primary"},
			{"pin": "8888", "label": "secondary"}
		],
		"secret": "top",
		"deep": {
			"secret": {"inner": "val"},
			"nested": [
				{"token": "t1", "ok": true},
				{"token": "t2", "ok": false}
			]
		},
		"meta": {"api.key": "k-secret", "env": "prod"}
	}`)

	masked := m.MaskPayload(input)

	dec := json.NewDecoder(bytes.NewReader(masked))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("decode masked JSON: %v", err)
	}

	// Large int64 beyond float64 2^53 precision preserved verbatim.
	if num, ok := doc["orderId"].(json.Number); !ok || num.String() != "9007199254740993" {
		t.Fatalf("orderId = %T(%v), want json.Number(9007199254740993)", doc["orderId"], doc["orderId"])
	}

	cust := doc["customer"].(map[string]any)
	if cust["ssn"] != RedactedValue || cust["name"] != "Alice" {
		t.Fatalf("unexpected customer: %+v", cust)
	}

	items := doc["items"].([]any)
	for i, raw := range items {
		item := raw.(map[string]any)
		if item["cardNumber"] != RedactedValue {
			t.Fatalf("items[%d].cardNumber = %v, want %s", i, item["cardNumber"], RedactedValue)
		}
	}

	arr := doc["arr"].([]any)
	if arr[0].(map[string]any)["pin"] != RedactedValue {
		t.Fatalf("arr[0].pin not masked: %+v", arr[0])
	}
	if arr[1].(map[string]any)["pin"] != "8888" {
		t.Fatalf("arr[1].pin should remain unmasked, got %+v", arr[1])
	}

	if doc["secret"] != RedactedValue {
		t.Fatalf("root secret = %v, want %s", doc["secret"], RedactedValue)
	}

	deep := doc["deep"].(map[string]any)
	if deep["secret"] != RedactedValue {
		t.Fatalf("deep.secret = %v, want %s", deep["secret"], RedactedValue)
	}
	for i, raw := range deep["nested"].([]any) {
		n := raw.(map[string]any)
		if n["token"] != RedactedValue {
			t.Fatalf("deep.nested[%d].token = %v, want %s", i, n["token"], RedactedValue)
		}
	}

	meta := doc["meta"].(map[string]any)
	if meta["api.key"] != RedactedValue || meta["env"] != "prod" {
		t.Fatalf("unexpected meta: %+v", meta)
	}
}

func TestMaskerNonJSONAndInvalidPaths(t *testing.T) {
	t.Parallel()

	m, err := NewMasker(bundle.AuditConfig{MaskJSONPaths: []string{"$.a"}}, nil)
	if err != nil {
		t.Fatalf("NewMasker() error = %v", err)
	}

	xmlPayload := []byte(`<order><secret>abc</secret></order>`)
	if got := m.MaskPayload(xmlPayload); !bytes.Equal(got, xmlPayload) {
		t.Fatalf("XML payload modified: %q", got)
	}
	if got := m.MaskPayload(nil); got != nil {
		t.Fatalf("nil payload = %v, want nil", got)
	}
	truncatedJSON := []byte(`{"a": `)
	if got := m.MaskPayload(truncatedJSON); !bytes.Equal(got, truncatedJSON) {
		t.Fatalf("malformed JSON modified: %q", got)
	}

	badPaths := []string{
		"",
		"$",
		"a.b",
		"$.",
		"$..",
		"$.items[]",
		"$.items[-1]",
		"$.items[foo]",
		"$.items['unterminated]",
	}
	for _, p := range badPaths {
		if _, err := NewMasker(bundle.AuditConfig{MaskJSONPaths: []string{p}}, nil); err == nil {
			t.Fatalf("expected error for invalid JSONPath %q", p)
		} else if !strings.Contains(err.Error(), "maskJsonPaths") {
			t.Fatalf("unexpected error for %q: %v", p, err)
		}
	}
}
