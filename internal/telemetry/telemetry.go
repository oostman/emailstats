// Package telemetry exports OpenTelemetry metrics, traces and logs over OTLP/HTTP.
//
// It is configured with the standard OpenTelemetry environment variables, for example
// OTEL_EXPORTER_OTLP_ENDPOINT, OTEL_SERVICE_NAME and OTEL_METRIC_EXPORT_INTERVAL.
// Without an endpoint it does nothing, so the service runs fine without a collector.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const defaultServiceName = "emailstats"

// flushTimeout bounds how long Stop waits to deliver buffered telemetry.
const flushTimeout = 5 * time.Second

// Enabled reports whether OTLP export is configured through the environment.
func Enabled() bool {
	if v, _ := os.LookupEnv("OTEL_SDK_DISABLED"); v == "true" {
		return false
	}
	for _, key := range []string{
		"OTEL_EXPORTER_OTLP_ENDPOINT",
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
		"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
	} {
		if v, ok := os.LookupEnv(key); ok && v != "" {
			return true
		}
	}
	return false
}

// Setup installs the global OpenTelemetry providers when OTLP export is configured and returns a
// function that flushes and shuts them down. Without configuration it does nothing and the returned
// function is a no-op.
func Setup(ctx context.Context) (shutdown func(context.Context) error, err error) {
	if !Enabled() {
		return func(context.Context) error { return nil }, nil
	}
	ctx, cancel := context.WithTimeout(ctx, flushTimeout)
	defer cancel()

	// Environment settings are applied last, so OTEL_SERVICE_NAME overrides the default.
	res, err := resource.New(ctx,
		resource.WithAttributes(attribute.String("service.name", defaultServiceName)),
		resource.WithFromEnv(),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry resource: %w", err)
	}
	metricExporter, err := otlpmetrichttp.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("metric exporter: %w", err)
	}
	traceExporter, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("trace exporter: %w", err), metricExporter.Shutdown(ctx))
	}
	logExporter, err := otlploghttp.New(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("log exporter: %w", err), metricExporter.Shutdown(ctx), traceExporter.Shutdown(ctx))
	}

	meters := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter)),
	)
	traces := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(traceExporter))
	logs := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(logExporter)))
	otel.SetMeterProvider(meters)
	otel.SetTracerProvider(traces)
	otel.SetLoggerProvider(logs)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))

	return func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, flushTimeout)
		defer cancel()
		return errors.Join(meters.Shutdown(ctx), traces.Shutdown(ctx), logs.Shutdown(ctx))
	}, nil
}

// LogHandler also sends records to the OpenTelemetry log pipeline when export is enabled, so logs
// reach the same backend as metrics and traces. Records logged with a span context carry its trace ID.
// Both outputs apply level. Without export configured it returns base unchanged.
func LogHandler(base slog.Handler, level slog.Leveler) slog.Handler {
	if !Enabled() {
		return base
	}
	return levelHandler{level: level, Handler: slog.NewMultiHandler(base, otelslog.NewHandler("github.com/oostman/emailstats"))}
}

// levelHandler drops records below level, which the OTel handler does not do on its own.
type levelHandler struct {
	level slog.Leveler
	slog.Handler
}

func (h levelHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= h.level.Level() && h.Handler.Enabled(ctx, l)
}

func (h levelHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return levelHandler{level: h.level, Handler: h.Handler.WithAttrs(attrs)}
}

func (h levelHandler) WithGroup(name string) slog.Handler {
	return levelHandler{level: h.level, Handler: h.Handler.WithGroup(name)}
}
