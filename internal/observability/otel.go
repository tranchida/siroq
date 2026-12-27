package observability

import (
	"context"
	"strings"

	"github.com/tranchida/gocamel"
	gocamelotel "github.com/tranchida/gocamel/observability/otel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// InitTracer configures global OpenTelemetry W3C TraceContext propagation and
// an optional OTLP/HTTP trace exporter when otlpEndpoint is non-empty.
func InitTracer(ctx context.Context, serviceName, serviceVersion, otlpEndpoint string) (func(context.Context) error, error) {
	if serviceName == "" {
		serviceName = "siroq"
	}
	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(serviceName),
		semconv.ServiceVersion(serviceVersion),
	)

	var opts []sdktrace.TracerProviderOption
	opts = append(opts, sdktrace.WithResource(res))

	if endpoint := strings.TrimSpace(otlpEndpoint); endpoint != "" {
		expOpts := []otlptracehttp.Option{}
		if strings.HasPrefix(endpoint, "http://") {
			expOpts = append(expOpts, otlptracehttp.WithEndpointURL(endpoint))
		} else if strings.HasPrefix(endpoint, "https://") {
			expOpts = append(expOpts, otlptracehttp.WithEndpointURL(endpoint))
		} else {
			expOpts = append(expOpts, otlptracehttp.WithEndpoint(endpoint), otlptracehttp.WithInsecure())
		}
		exporter, err := otlptracehttp.New(ctx, expOpts...)
		if err != nil {
			return nil, err
		}
		opts = append(opts, sdktrace.WithBatcher(exporter))
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	return tp.Shutdown, nil
}

// TracingInterceptor extracts incoming W3C traceparent/tracestate headers from
// the Exchange into exchange.Context and delegates to gocamel/observability/otel.
func TracingInterceptor() gocamel.RouteInterceptor {
	base := gocamelotel.Tracing()
	return func(route *gocamel.Route, next func(*gocamel.Exchange) error) func(*gocamel.Exchange) error {
		wrapped := base(route, next)
		return func(exchange *gocamel.Exchange) error {
			if exchange != nil && exchange.GetIn() != nil {
				carrier := propagation.MapCarrier{}
				if tp, ok := exchange.GetIn().GetHeaderAsString("traceparent"); ok && tp != "" {
					carrier.Set("traceparent", tp)
				}
				if ts, ok := exchange.GetIn().GetHeaderAsString("tracestate"); ok && ts != "" {
					carrier.Set("tracestate", ts)
				}
				if len(carrier) > 0 {
					parentCtx := exchange.Context
					if parentCtx == nil {
						parentCtx = context.Background()
					}
					exchange.Context = otel.GetTextMapPropagator().Extract(parentCtx, carrier)
				}
			}
			return wrapped(exchange)
		}
	}
}
