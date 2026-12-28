package ui

import (
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	yamldsl "github.com/tranchida/gocamel/dsl/yaml"
	"github.com/tranchida/siroq/internal/controlplane"
	"github.com/tranchida/siroq/internal/store"
)

func TestRenderRouteGraph(t *testing.T) {
	t.Parallel()

	yamlSrc := `- route:
    id: orders-ingest
    description: "Route de test avec branches et DLQ"
    errorHandler:
      deadLetterChannel:
        deadLetterUri: "nats:siroq.dlq.orders.ingest"
        handled: true
        redeliveryPolicy:
          maximumRedeliveries: 3
    from:
      uri: "direct:orders-in?token={{secret:erp.token}}"
      steps:
        - setHeader:
            name: "X-Channel"
            constant: "web"
        - choice:
            when:
              - simple: "${body} == 'ok'"
                steps:
                  - to: "mock:accepted"
            otherwise:
              steps:
                - to: "mock:rejected"
`
	graph, err := yamldsl.ParseGraph(strings.NewReader(yamlSrc))
	if err != nil {
		t.Fatalf("ParseGraph() error = %v", err)
	}
	if len(graph.Routes) != 1 {
		t.Fatalf("expected 1 route, got %d", len(graph.Routes))
	}

	rendered := RenderRouteGraph("orders-sync", 0, graph.Routes[0])
	if rendered.RouteID != "orders-ingest" {
		t.Fatalf("RouteID = %q, want orders-ingest", rendered.RouteID)
	}
	if !strings.HasPrefix(rendered.SVG, "<svg ") || !strings.HasSuffix(rendered.SVG, "</svg>") {
		t.Fatalf("invalid SVG wrapper")
	}
	if !strings.Contains(rendered.SVG, `hx-get="/ui/mediations/orders-sync/node?route=orders-ingest`) {
		t.Fatalf("expected clickable HTMX node attributes in SVG")
	}
	if !strings.Contains(rendered.SVG, "deadLetterChannel") || !strings.Contains(rendered.SVG, "on error") {
		t.Fatalf("expected errorHandler node and dashed edge in SVG")
	}
	if len(rendered.Nodes) < 5 {
		t.Fatalf("expected at least 5 indexed nodes (from, setHeader, choice, branches, errorHandler), got %d", len(rendered.Nodes))
	}
	fromNode, ok := rendered.Nodes["from-0"]
	if !ok {
		t.Fatalf("missing from-0 node in lookup table")
	}
	if !strings.Contains(fromNode.URI, "{{secret:erp.token}}") {
		t.Fatalf("expected secret placeholder preserved symbolically in from URI, got %q", fromNode.URI)
	}
}

func TestComputeLineDiffAndFormatPayload(t *testing.T) {
	t.Parallel()

	t.Run("line diff detects additions and deletions", func(t *testing.T) {
		t.Parallel()
		lines := ComputeLineDiff("line1\nold\nline3", "line1\nnew\nline3\nextra")
		if !HasDiffChanges(lines) {
			t.Fatal("expected diff changes")
		}
		var sawAdd, sawDel, sawCtx bool
		for _, l := range lines {
			switch l.Kind {
			case "add":
				sawAdd = true
			case "del":
				sawDel = true
			case "ctx":
				sawCtx = true
			}
		}
		if !sawAdd || !sawDel || !sawCtx {
			t.Fatalf("expected add/del/ctx lines, got %+v", lines)
		}
	})

	t.Run("format JSON payload pretty prints", func(t *testing.T) {
		t.Parallel()
		formatted, kind := FormatPayloadForDisplay([]byte(`{"a":1,"b":"ok"}`))
		if kind != "json" {
			t.Fatalf("kind = %q, want json", kind)
		}
		if !strings.Contains(formatted, "\n  \"a\": 1") {
			t.Fatalf("expected indented JSON, got %q", formatted)
		}
	})

	t.Run("format XML and binary payloads", func(t *testing.T) {
		t.Parallel()
		_, xmlKind := FormatPayloadForDisplay([]byte(`<order id="1"/>`))
		if xmlKind != "xml" {
			t.Fatalf("xmlKind = %q, want xml", xmlKind)
		}
		binFmt, binKind := FormatPayloadForDisplay([]byte{0xff, 0xfe, 0x00, 0x01})
		if binKind != "binary" || !strings.Contains(binFmt, "Binary payload") {
			t.Fatalf("unexpected binary result: kind=%q fmt=%q", binKind, binFmt)
		}
	})

	t.Run("parseKeyValueLines", func(t *testing.T) {
		t.Parallel()
		got := parseKeyValueLines("X-A=1\n  X-B = hello=world \ninvalid\n")
		if got["X-A"] != "1" || got["X-B"] != "hello=world" || len(got) != 2 {
			t.Fatalf("unexpected parsed headers: %+v", got)
		}
	})
}

func TestWriteSSEEvent(t *testing.T) {
	t.Parallel()

	rec := httptest.NewRecorder()
	err := writeSSEEvent(rec, rec, "dashboard-kpis", "<div>\r\n  <span>42</span>\n</div>")
	if err != nil {
		t.Fatalf("writeSSEEvent() error = %v", err)
	}
	want := "event: dashboard-kpis\ndata: <div>\ndata:   <span>42</span>\ndata: </div>\n\n"
	if !bytes.Equal(rec.Body.Bytes(), []byte(want)) {
		t.Fatalf("SSE frame mismatch:\ngot:  %q\nwant: %q", rec.Body.String(), want)
	}
	if !rec.Flushed {
		t.Fatal("expected SSE response to be flushed")
	}
}

func TestMediationDetailPageRendersJSEditorHost(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	err := MediationDetailPage(MediationDetailData{
		Meta: PageMeta{Title: "orders", ActiveNav: "mediations"},
		Mediation: store.Mediation{
			Name:          "orders",
			ActiveVersion: "1.0.0",
			Status:        "DEPLOYED",
		},
		ScriptFiles: []controlplane.ScriptFileSource{
			{
				File:   "scripts/enrich.js",
				Source: "export default function(exchange) { return exchange; }",
			},
		},
	}).Render(context.Background(), &buf)
	if err != nil {
		t.Fatalf("MediationDetailPage().Render() error = %v", err)
	}

	html := buf.String()
	if !strings.Contains(html, `data-cm-target="edit-script-0"`) {
		t.Fatalf("expected CodeMirror host targeting edit-script-0")
	}
	if !strings.Contains(html, `data-cm-mode="javascript"`) {
		t.Fatalf("expected CodeMirror javascript mode on script editor host")
	}
}
