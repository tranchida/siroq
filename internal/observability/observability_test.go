package observability_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tranchida/gocamel"
	"github.com/tranchida/siroq/internal/observability"
)

func TestMetricsAndOTelInterceptors(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	shutdown, err := observability.InitTracer(ctx, "siroq-test", "1.0.0", "")
	if err != nil {
		t.Fatalf("InitTracer() error = %v", err)
	}
	defer func() { _ = shutdown(ctx) }()

	m := observability.NewMetrics()
	m.RecordGatewayMessage("Publish", "orders.ingest", "ok")
	m.SetAuditQueueDepth(7)
	m.SetDLQMessages(2)
	m.SetSingletonLeader("eng-1", "default", "cron-sync", true)

	cctx := gocamel.NewCamelContext()
	route := cctx.CreateRoute().SetID("metrics-route")
	route.From("direct:metrics-in").
		SetBody("ok").
		To("mock:metrics-out")
	route.Intercept(observability.TracingInterceptor())
	route.Intercept(m.RouteInterceptor("orders-med"))

	if err := cctx.Start(); err != nil {
		t.Fatalf("cctx.Start() error = %v", err)
	}
	defer func() { _ = cctx.Stop() }()

	ex := gocamel.NewExchange(ctx)
	ex.GetIn().SetHeader("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	ex.GetIn().SetBody("hello")
	if err := route.Process(ex); err != nil {
		t.Fatalf("route.Process() error = %v", err)
	}

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, metric := range []string{
		"siroq_route_exchanges_total",
		"siroq_route_duration_seconds",
		"siroq_gateway_messages_total",
		"siroq_audit_queue_depth 7",
		"siroq_dlq_messages 2",
		`siroq_engine_singleton_leader{engine_id="eng-1",group="default",mediation="cron-sync"} 1`,
		"gocamel_exchanges_total",
	} {
		if !strings.Contains(body, metric) {
			t.Fatalf("expected metric %q in /metrics output", metric)
		}
	}
}
