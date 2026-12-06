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
	"path"
	"strings"
	"unicode/utf8"
)

// openArchive opens the dataset archive, which must be a regular file because it is read twice.
func openArchive(file string) (*os.File, error) {
	info, err := os.Stat(file)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", file)
	}
	return os.Open(file)
}

type contextReader struct {
	ctx context.Context
	io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := context.Cause(r.ctx); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

// eachFile walks all regular files. Its reader is only valid during the callback.
func eachFile(ctx context.Context, raw io.Reader, fn func(string, io.Reader) error) error {
	gz, err := gzip.NewReader(contextReader{ctx, raw})
	if err != nil {
		return fmt.Errorf("read gzip: %w", err)
	}
	defer gz.Close() //nolint:errcheck

	uncompressed := contextReader{ctx, gz}
	tr := tar.NewReader(uncompressed)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			// The tar end marker comes before the gzip trailer. Reading to the end verifies the
			// checksum, so a truncated or corrupt archive is an error instead of a short dataset.
			if _, err := io.Copy(io.Discard, uncompressed); err != nil {
				return fmt.Errorf("read gzip: %w", err)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("read tar: %w", err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		if hdr.Size > maxEmailBytes {
			return fmt.Errorf("archive member %q exceeds the %d MiB email limit", hdr.Name, maxEmailBytes>>20)
		}
		name := path.Clean(hdr.Name)
		if name == "." || name == ".." || path.IsAbs(name) || strings.HasPrefix(name, "../") ||
			strings.ContainsAny(hdr.Name, "\\\x00") || !utf8.ValidString(hdr.Name) {
			return fmt.Errorf("invalid archive member path %q", hdr.Name)
		}
		if err := fn(hdr.Name, tr); err != nil {
			return err
		}
	}
}

// countFiles reads the entire archive so progress can be reported before the first batch is written.
func countFiles(ctx context.Context, raw io.Reader) (int64, error) {
	var n int64
	err := eachFile(ctx, raw, func(string, io.Reader) error {
		n++
		return nil
	})
	return n, err
}
