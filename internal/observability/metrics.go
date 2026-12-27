package observability

import (
	"errors"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/tranchida/gocamel"
	gocamelprom "github.com/tranchida/gocamel/observability/prometheus"
)

// Metrics owns an isolated Prometheus Registry exposing Siroq and GoCamel metrics on /metrics.
type Metrics struct {
	registry              *prometheus.Registry
	routeExchangesTotal   *prometheus.CounterVec
	routeDurationSeconds  *prometheus.HistogramVec
	gatewayMessagesTotal  *prometheus.CounterVec
	auditQueueDepth       prometheus.Gauge
	dlqMessages           prometheus.Gauge
	engineSingletonLeader *prometheus.GaugeVec
}

// NewMetrics creates a new isolated Prometheus metrics registry with Go, process,
// GoCamel, and Siroq operational collectors registered.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		registry: reg,
		routeExchangesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "siroq_route_exchanges_total",
			Help: "Total number of exchanges processed by Siroq mediation routes.",
		}, []string{"mediation", "route_id", "status"}),
		routeDurationSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "siroq_route_duration_seconds",
			Help:    "Duration of Siroq mediation route executions in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"mediation", "route_id"}),
		gatewayMessagesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "siroq_gateway_messages_total",
			Help: "Total number of SDK messages handled by Siroq Gateway.",
		}, []string{"method", "destination", "status"}),
		auditQueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "siroq_audit_queue_depth",
			Help: "Current number of messages buffered in the SIROQ_AUDIT JetStream stream.",
		}),
		dlqMessages: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "siroq_dlq_messages",
			Help: "Current number of dead-lettered messages stored in SIROQ_DLQ.",
		}),
		engineSingletonLeader: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "siroq_engine_singleton_leader",
			Help: "1 if this engine currently holds the distributed singleton leader lease, 0 if standby.",
		}, []string{"engine_id", "group", "mediation"}),
	}

	reg.MustRegister(
		m.routeExchangesTotal,
		m.routeDurationSeconds,
		m.gatewayMessagesTotal,
		m.auditQueueDepth,
		m.dlqMessages,
		m.engineSingletonLeader,
	)
	return m
}

// Registry returns the underlying Prometheus registry.
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }

// Handler returns the standard Prometheus /metrics HTTP handler.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// RouteInterceptor returns a gocamel.RouteInterceptor recording both Siroq and GoCamel Prometheus metrics.
func (m *Metrics) RouteInterceptor(mediationName string) gocamel.RouteInterceptor {
	camelInterceptor := gocamelprom.MetricsWith(m.registry)
	return func(route *gocamel.Route, next func(*gocamel.Exchange) error) func(*gocamel.Exchange) error {
		wrapped := camelInterceptor(route, next)
		return func(exchange *gocamel.Exchange) error {
			routeID := ""
			if route != nil {
				routeID = route.ID
			}
			start := time.Now()
			err := wrapped(exchange)
			m.routeDurationSeconds.WithLabelValues(mediationName, routeID).Observe(time.Since(start).Seconds())
			status := "ok"
			if err != nil && !errors.Is(err, gocamel.ErrStopRouting) {
				status = "error"
			} else if gocamel.IsDeadLettered(exchange) {
				status = "dlq"
			}
			m.routeExchangesTotal.WithLabelValues(mediationName, routeID, status).Inc()
			return err
		}
	}
}

// RecordGatewayMessage increments siroq_gateway_messages_total.
func (m *Metrics) RecordGatewayMessage(method, destination, status string) {
	if m == nil {
		return
	}
	m.gatewayMessagesTotal.WithLabelValues(method, destination, status).Inc()
}

// SetAuditQueueDepth updates siroq_audit_queue_depth.
func (m *Metrics) SetAuditQueueDepth(depth float64) {
	if m == nil {
		return
	}
	m.auditQueueDepth.Set(depth)
}

// SetDLQMessages updates siroq_dlq_messages.
func (m *Metrics) SetDLQMessages(count float64) {
	if m == nil {
		return
	}
	m.dlqMessages.Set(count)
}

// SetSingletonLeader records leadership (1 = leader, 0 = standby) for a singleton mediation.
func (m *Metrics) SetSingletonLeader(engineID, group, mediation string, isLeader bool) {
	if m == nil {
		return
	}
	val := 0.0
	if isLeader {
		val = 1.0
	}
	m.engineSingletonLeader.WithLabelValues(engineID, group, mediation).Set(val)
}
