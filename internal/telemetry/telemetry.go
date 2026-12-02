// Package telemetry is a runner module that exports OpenTelemetry metrics and traces over OTLP/HTTP.
//
// It is configured with the standard OpenTelemetry environment variables, for example
// OTEL_EXPORTER_OTLP_ENDPOINT, OTEL_SERVICE_NAME and OTEL_METRIC_EXPORT_INTERVAL.
// Without an endpoint it does nothing, so the service runs fine without a collector.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const defaultServiceName = "emailstats"

// flushTimeout bounds how long Stop waits to deliver buffered telemetry.
const flushTimeout = 5 * time.Second

// Mod installs the global OpenTelemetry providers in Init and flushes them in Stop.
type Mod struct {
	meters *sdkmetric.MeterProvider
	traces *sdktrace.TracerProvider

	once sync.Once
	done chan struct{}
}

// New returns the telemetry module.
func New() *Mod { return &Mod{done: make(chan struct{})} }

func (m *Mod) ID() string { return "telemetry" }

// Enabled reports whether OTLP export is configured through the environment.
func Enabled() bool {
	if v, _ := os.LookupEnv("OTEL_SDK_DISABLED"); v == "true" {
		return false
	}
	for _, key := range []string{
		"OTEL_EXPORTER_OTLP_ENDPOINT",
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
	} {
		if v, ok := os.LookupEnv(key); ok && v != "" {
			return true
		}
	}
	return false
}

func (m *Mod) Init() error {
	if !Enabled() {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()

	// Environment settings are applied last, so OTEL_SERVICE_NAME overrides the default.
	res, err := resource.New(ctx,
		resource.WithAttributes(attribute.String("service.name", defaultServiceName)),
		resource.WithFromEnv(),
	)
	if err != nil {
		return fmt.Errorf("telemetry resource: %w", err)
	}
	metricExporter, err := otlpmetrichttp.New(ctx)
	if err != nil {
		return fmt.Errorf("metric exporter: %w", err)
	}
	traceExporter, err := otlptracehttp.New(ctx)
	if err != nil {
		return fmt.Errorf("trace exporter: %w", err)
	}

	m.meters = sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter)),
	)
	m.traces = sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(traceExporter))
	otel.SetMeterProvider(m.meters)
	otel.SetTracerProvider(m.traces)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	return nil
}

func (m *Mod) Run() error {
	<-m.done
	return nil
}

// Stop flushes and shuts down the exporters, so the last metrics and spans are not lost.
func (m *Mod) Stop() error {
	m.once.Do(func() { close(m.done) })
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	var errs []error
	if m.meters != nil {
		errs = append(errs, m.meters.Shutdown(ctx))
	}
	if m.traces != nil {
		errs = append(errs, m.traces.Shutdown(ctx))
	}
	return errors.Join(errs...)
}
