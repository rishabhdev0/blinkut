// Package telemetry configures OpenTelemetry distributed tracing and Prometheus RED/business metrics.
package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
	"go.opentelemetry.io/otel/trace"
)

// InitTracing configures the global OpenTelemetry TracerProvider and W3C TraceContext propagator.
// When otlpEndpoint is empty, traces remain local-only so real 128-bit trace IDs are still generated
// and correlated across logs and downstream headers without network retries.
func InitTracing(ctx context.Context, serviceName, otlpEndpoint string, log *slog.Logger) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	res, err := resource.New(
		ctx,
		resource.WithAttributes(semconv.ServiceName(serviceName)),
	)
	if err != nil {
		return nil, fmt.Errorf("create otel resource: %w", err)
	}

	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())),
	}

	endpoint := strings.TrimSpace(otlpEndpoint)
	if endpoint != "" {
		expOpts := []otlptracehttp.Option{
			otlptracehttp.WithTimeout(2 * time.Second),
		}
		if strings.HasPrefix(endpoint, "http://") || strings.HasPrefix(endpoint, "https://") {
			expOpts = append(expOpts, otlptracehttp.WithEndpointURL(endpoint))
		} else {
			expOpts = append(expOpts, otlptracehttp.WithEndpoint(endpoint), otlptracehttp.WithInsecure())
		}
		exp, expErr := otlptracehttp.New(ctx, expOpts...)
		if expErr != nil {
			if log != nil {
				log.Warn("otel_exporter_init_failed_local_fallback", slog.String("error", expErr.Error()))
			}
		} else {
			opts = append(opts, sdktrace.WithBatcher(exp,
				sdktrace.WithBatchTimeout(2*time.Second),
			))
		}
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// TraceIDFromContext returns the active OpenTelemetry trace ID when valid, or "".
func TraceIDFromContext(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if sc.IsValid() {
		return sc.TraceID().String()
	}
	return ""
}
