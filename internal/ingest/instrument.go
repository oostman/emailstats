package ingest

import (
	"context"
	"fmt"
	"time"

	"github.com/oostman/emailstats/internal/store"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// instruments holds the metrics and tracer used by the service. They come from the OTel API,
// so they do nothing unless the application installed an SDK.
type instruments struct {
	tracer trace.Tracer

	filesProcessed  metric.Int64Counter
	filesSkipped    metric.Int64Counter
	emailsInserted  metric.Int64Counter
	emailsDuplicate metric.Int64Counter
	running         metric.Int64UpDownCounter
	batchDuration   metric.Float64Histogram
	runDuration     metric.Float64Histogram
}

func newInstruments(m metric.Meter, t trace.Tracer) (*instruments, error) {
	i := &instruments{tracer: t}
	var err error
	counter := func(name, desc, unit string) metric.Int64Counter {
		c, e := m.Int64Counter(name, metric.WithDescription(desc), metric.WithUnit(unit))
		err = firstErr(err, e, name)
		return c
	}
	histogram := func(name, desc string, boundaries ...float64) metric.Float64Histogram {
		h, e := m.Float64Histogram(name, metric.WithDescription(desc), metric.WithUnit("s"),
			metric.WithExplicitBucketBoundaries(boundaries...))
		err = firstErr(err, e, name)
		return h
	}
	i.filesProcessed = counter("emailstats.files.processed", "Archive files processed", "{file}")
	i.filesSkipped = counter("emailstats.files.skipped", "Archive files that were not usable emails", "{file}")
	i.emailsInserted = counter("emailstats.emails.inserted", "Unique emails stored", "{email}")
	i.emailsDuplicate = counter("emailstats.emails.duplicate", "Emails skipped because an identical one was already stored", "{email}")
	i.batchDuration = histogram("emailstats.batch.duration", "Time to write one batch to the database",
		0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
	i.runDuration = histogram("emailstats.ingest.duration", "Duration of an ingestion run",
		0.1, 0.5, 1, 2.5, 5, 10, 15, 20, 30, 45, 60, 120, 300, 600)
	run, e := m.Int64UpDownCounter("emailstats.ingest.running", metric.WithDescription("Ingestions currently running"), metric.WithUnit("{run}"))
	err = firstErr(err, e, "emailstats.ingest.running")
	i.running = run
	return i, err
}

func firstErr(prev, err error, name string) error {
	if prev != nil || err == nil {
		return prev
	}
	return fmt.Errorf("create instrument %s: %w", name, err)
}

// recordBatch counts a written batch. Duplicates are the usable files that did not add a new email.
func (i *instruments) recordBatch(ctx context.Context, b BatchStats) {
	i.filesProcessed.Add(ctx, int64(b.Files))
	i.filesSkipped.Add(ctx, int64(b.Skipped))
	i.emailsInserted.Add(ctx, b.Inserted)
	i.emailsDuplicate.Add(ctx, int64(b.Files-b.Skipped)-b.Inserted)
	i.batchDuration.Record(ctx, b.Duration.Seconds())
}

// startRun opens the run span and marks the run as running.
func (i *instruments) startRun(ctx context.Context, runID int64) (context.Context, trace.Span) {
	ctx, span := i.tracer.Start(ctx, "ingest.run", trace.WithAttributes(attribute.Int64("run_id", runID)))
	i.running.Add(ctx, 1)
	return ctx, span
}

// endRun closes the run span and records the outcome, one of finished, failed, interrupted or lost.
func (i *instruments) endRun(ctx context.Context, span trace.Span, outcome string, err error, took time.Duration) {
	i.running.Add(ctx, -1)
	i.runDuration.Record(ctx, took.Seconds(), metric.WithAttributes(attribute.String("outcome", outcome)))
	span.SetAttributes(attribute.String("outcome", outcome))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, outcome)
	}
	span.End()
}

// tracedWriter wraps a BatchWriter so every batch write is a span.
type tracedWriter struct {
	inner  BatchWriter
	tracer trace.Tracer
}

func (w tracedWriter) InsertBatch(ctx context.Context, runID, sourceID int64, items []store.Item, files, skipped int) (int64, error) {
	ctx, span := w.tracer.Start(ctx, "ingest.batch", trace.WithAttributes(
		attribute.Int("files", files), attribute.Int("skipped", skipped)))
	defer span.End()
	inserted, err := w.inner.InsertBatch(ctx, runID, sourceID, items, files, skipped)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "insert batch failed")
		return 0, err
	}
	span.SetAttributes(attribute.Int64("inserted", inserted))
	return inserted, nil
}
