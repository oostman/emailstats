// Package ingest reads the dataset archive and loads unique emails into the store.
package ingest

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"unicode/utf8"
)

// Source is where the dataset archive comes from. Only local files exist today;
// an object storage implementation can be added without touching the pipeline.
type Source interface {
	// URI identifies the source in the database.
	URI() string
	// Open returns the raw .tar.gz stream.
	Open(ctx context.Context) (io.ReadSeekCloser, error)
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

func (f FileSource) Open(ctx context.Context) (io.ReadSeekCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info, err := os.Stat(f.Path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", f.Path)
	}
	return os.Open(f.Path)
}

// openArchive closes a blocked source on cancellation. The caller must release it on completion.
func openArchive(ctx context.Context, src Source) (io.ReadSeekCloser, func(), error) {
	rc, err := src.Open(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("open %s: %w", src.URI(), err)
	}
	closeSource := sync.OnceFunc(func() { _ = rc.Close() })
	stopClose := context.AfterFunc(ctx, closeSource)
	return &archiveStream{ReadSeekCloser: rc, closeSource: closeSource}, func() { stopClose(); closeSource() }, nil
}

type archiveStream struct {
	io.ReadSeekCloser
	closeSource func()
}

func (s *archiveStream) Close() error {
	s.closeSource()
	return nil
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

// countAndHashArchive reads the entire compressed archive so progress and retry identity
// can be established before the first batch is written.
func countAndHashArchive(ctx context.Context, raw io.Reader) (int64, [32]byte, error) {
	digest := sha256.New()
	var n int64
	err := eachFile(ctx, io.TeeReader(raw, digest), func(string, io.Reader) error {
		n++
		return nil
	})
	return n, [32]byte(digest.Sum(nil)), err
}
