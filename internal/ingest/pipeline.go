package ingest

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/oostman/emailstats/internal/email"
	"github.com/oostman/emailstats/internal/store"
)

// BatchWriter persists a batch of parsed emails. store.Store implements it.
type BatchWriter interface {
	InsertBatch(ctx context.Context, runID, sourceID int64, items []store.Item, files, skipped int) (inserted int64, err error)
}

// BatchStats describes one written batch.
type BatchStats struct {
	Files    int
	Skipped  int
	Inserted int64
	Duration time.Duration
}

// Options tunes Process.
type Options struct {
	Workers   int
	BatchSize int
	// OnBatch is called after every written batch. It may be nil.
	OnBatch func(BatchStats)
}

const maxEmailBytes = 32 << 20

type job struct {
	path string
	raw  []byte
}

type parsed struct {
	item store.Item
	ok   bool
}

// Process streams the archive through parse workers into batched writes:
//
//	archive reader -> workers (parse and hash) -> batcher (one transaction per batch)
//
// The channels are bounded, so a slow database slows the reader instead of growing memory.
// The first error from any stage cancels the others and is returned. Re-running over
// the same archive is safe because the writer skips emails it already stored.
func Process(ctx context.Context, raw io.ReadCloser, w BatchWriter, runID, sourceID int64, opt Options) error {
	ctx, cancel := context.WithCancelCause(ctx)
	stopClose := context.AfterFunc(ctx, func() { _ = raw.Close() })

	jobs := make(chan job, opt.Workers*2)
	results := make(chan parsed, opt.Workers*2)

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer close(jobs)
		err := eachFile(ctx, raw, func(path string, r io.Reader) error {
			raw, err := io.ReadAll(r) // eachFile enforces the member size limit
			if err != nil {
				return fmt.Errorf("read %s: %w", path, err)
			}
			select {
			case jobs <- job{path, raw}:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		})
		if err != nil {
			cancel(err)
		}
	}()

	var workers sync.WaitGroup
	for range opt.Workers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for j := range jobs {
				res := parse(j)
				select {
				case results <- res:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	go func() {
		workers.Wait()
		close(results)
	}()

	defer func() {
		cancel(nil)
		<-readerDone
		for range results {
			// Drain until the workers and their closer have finished.
		}
		stopClose()
	}()

	var (
		items          []store.Item
		files, skipped int
	)
	flush := func() error {
		if files == 0 {
			return nil
		}
		start := time.Now()
		inserted, err := w.InsertBatch(ctx, runID, sourceID, items, files, skipped)
		if err != nil {
			return err
		}
		if opt.OnBatch != nil {
			opt.OnBatch(BatchStats{Files: files, Skipped: skipped, Inserted: inserted, Duration: time.Since(start)})
		}
		items, files, skipped = items[:0], 0, 0
		return nil
	}

	for res := range results {
		files++
		if res.ok {
			items = append(items, res.item)
		} else {
			skipped++
		}
		if files >= opt.BatchSize {
			if err := flush(); err != nil {
				cancel(err)
				return err
			}
		}
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	return flush()
}

func parse(j job) parsed {
	e, err := email.Parse(j.raw)
	if err != nil {
		return parsed{}
	}
	return parsed{ok: true, item: store.Item{
		Hash:    e.Hash,
		Sender:  e.Sender,
		SentAt:  e.SentAt,
		Subject: e.Subject,
		Path:    j.path,
	}}
}
