package ingest_test

import (
	"context"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/store"
	"github.com/oostman/emailstats/internal/testdb"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func sumOf(t *testing.T, rm metricdata.ResourceMetrics, name string) int64 {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("metric %s is %T, want Sum[int64]", name, m.Data)
			}
			var total int64
			for _, dp := range sum.DataPoints {
				total += dp.Value
			}
			return total
		}
	}
	t.Fatalf("metric %s not found", name)
	return 0
}

// histogramCount sums the observations of a histogram. With attrs it counts only data points having exactly them.
func histogramCount(t *testing.T, rm metricdata.ResourceMetrics, name string, attrs ...attribute.KeyValue) uint64 {
	t.Helper()
	filter := attribute.NewSet(attrs...)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			hist, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				t.Fatalf("metric %s is %T, want Histogram[float64]", name, m.Data)
			}
			var n uint64
			for _, dp := range hist.DataPoints {
				if len(attrs) == 0 || dp.Attributes.Equals(&filter) {
					n += dp.Count
				}
			}
			return n
		}
	}
	t.Fatalf("metric %s not found", name)
	return 0
}

func TestService_EmitsMetricsAndSpans(t *testing.T) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	recorder := tracetest.NewSpanRecorder()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

	db := testdb.New(t, store.Migrate)
	svc, err := ingest.NewService(store.New(pool{db}), sampleArchive(t), ingest.Settings{
		Workers: 2, BatchSize: 2, HeartbeatInterval: 50 * time.Millisecond, StaleAfter: 5 * time.Second,
		Meter:  meterProvider.Meter("test"),
		Tracer: tracerProvider.Tracer("test"),
	}, quietLog)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Init(); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Start(ctx, false); err != nil {
		t.Fatal(err)
	}
	waitForState(t, svc, store.StateFinished)
	if err := svc.Stop(); err != nil { // waits until the run has recorded its outcome
		t.Fatal(err)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	counters := map[string]int64{
		"emailstats.files.processed":  5,
		"emailstats.files.skipped":    0,
		"emailstats.emails.inserted":  4,
		"emailstats.emails.duplicate": 1,
		"emailstats.ingest.running":   0,
	}
	for name, want := range counters {
		if got := sumOf(t, rm, name); got != want {
			t.Errorf("%s = %d, want %d", name, got, want)
		}
	}
	if n := histogramCount(t, rm, "emailstats.ingest.duration", attribute.String("outcome", "finished")); n != 1 {
		t.Errorf("emailstats.ingest.duration with outcome=finished count = %d, want 1", n)
	}
	if n := histogramCount(t, rm, "emailstats.batch.duration"); n != 3 { // 5 files in batches of 2
		t.Errorf("emailstats.batch.duration count = %d, want 3", n)
	}

	spans := map[string]int{}
	for _, s := range recorder.Ended() {
		spans[s.Name()]++
	}
	want := map[string]int{"ingest.run": 1, "ingest.count_files": 1, "ingest.batch": 3}
	for name, n := range want {
		if spans[name] != n {
			t.Errorf("spans named %s = %d, want %d (all: %v)", name, spans[name], n, spans)
		}
	}
}
