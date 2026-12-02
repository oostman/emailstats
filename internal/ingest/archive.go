// Package ingest reads the dataset archive and loads unique emails into the store.
package ingest

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Source is where the dataset archive comes from. Only local files exist today;
// an object storage implementation can be added without touching the pipeline.
type Source interface {
	// URI identifies the source in the database.
	URI() string
	// Open returns the raw .tar.gz stream.
	Open(ctx context.Context) (io.ReadCloser, error)
}

// FileSource reads the archive from a local path.
type FileSource struct{ Path string }

func (f FileSource) URI() string {
	abs, err := filepath.Abs(f.Path)
	if err != nil {
		abs = f.Path
	}
	return "file://" + abs
}

func (f FileSource) Open(context.Context) (io.ReadCloser, error) {
	return os.Open(f.Path)
}

// eachFile streams the archive and calls fn for every regular file. r is only valid during the call.
// Directory entries are skipped. It stops at the first error from fn or when ctx is done.
func eachFile(ctx context.Context, src Source, fn func(path string, r io.Reader) error) error {
	rc, err := src.Open(ctx)
	if err != nil {
		return fmt.Errorf("open %s: %w", src.URI(), err)
	}
	defer rc.Close() //nolint:errcheck
	gz, err := gzip.NewReader(rc)
	if err != nil {
		return fmt.Errorf("read gzip %s: %w", src.URI(), err)
	}
	defer gz.Close() //nolint:errcheck

	tr := tar.NewReader(gz)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			// The tar end marker comes before the gzip trailer. Reading to the end verifies the
			// checksum, so a truncated or corrupt archive is an error instead of a short dataset.
			if _, err := io.Copy(io.Discard, gz); err != nil {
				return fmt.Errorf("read gzip %s: %w", src.URI(), err)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("read tar %s: %w", src.URI(), err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		if err := fn(hdr.Name, tr); err != nil {
			return err
		}
	}
}

// CountFiles returns the number of regular files in the archive. It is a full pass over
// the compressed stream, so it is done once up front to give progress as processed / total.
func CountFiles(ctx context.Context, src Source) (int64, error) {
	var n int64
	err := eachFile(ctx, src, func(string, io.Reader) error {
		n++
		return nil
	})
	return n, err
}
