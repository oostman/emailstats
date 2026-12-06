package ingest

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/oostman/emailstats/internal/testutil"
)

func countArchive(ctx context.Context, path string) (int64, error) {
	raw, err := openArchive(path)
	if err != nil {
		return 0, err
	}
	defer raw.Close() //nolint:errcheck
	return countFiles(ctx, raw)
}

func TestCountFiles(t *testing.T) {
	tests := []struct {
		name  string
		files []testutil.File
		want  int64
	}{
		{"empty archive", nil, 0},
		{"only directories", []testutil.File{testutil.F("maildir/", ""), testutil.F("maildir/a/", "")}, 0},
		{"files and directories", []testutil.File{
			testutil.F("maildir/", ""),
			testutil.F("maildir/a/", ""),
			testutil.F("maildir/a/inbox/1.", "x"),
			testutil.F("maildir/a/inbox/2.", "y"),
			testutil.F("maildir/b/sent/1.", ""),
		}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := countArchive(t.Context(), testutil.WriteArchive(t, tt.files...))
			if err != nil {
				t.Fatalf("CountFiles() error = %v", err)
			}
			if got != tt.want {
				t.Errorf("CountFiles() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestCountFiles_Errors(t *testing.T) {
	notGzip := filepath.Join(t.TempDir(), "bad.tar.gz")
	if err := os.WriteFile(notGzip, []byte("not gzip"), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		path string
	}{
		{"missing file", filepath.Join(t.TempDir(), "nope.tar.gz")},
		{"not a regular file", t.TempDir()},
		{"not a gzip stream", notGzip},
		{"absolute member path", testutil.WriteArchive(t, testutil.F("/message", "email"))},
		{"member escapes archive root", testutil.WriteArchive(t, testutil.F("mail/../../message", "email"))},
		{"member named dot", testutil.WriteArchive(t, testutil.F(".", "email"))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := countArchive(t.Context(), tt.path); err == nil {
				t.Error("CountFiles() error = nil, want an error")
			}
		})
	}
}

func TestCountFiles_RejectsCorruptGzipTrailer(t *testing.T) {
	path := testutil.WriteArchive(t, testutil.F("maildir/a/inbox/1.", "x"))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-8] ^= 0xff // the CRC32 sits in the last 8 bytes of a gzip stream
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := countArchive(t.Context(), path); err == nil {
		t.Error("CountFiles() error = nil, want a checksum error")
	}
}

func TestCountFiles_StopsWhenContextCanceled(t *testing.T) {
	path := testutil.WriteArchive(t, testutil.F("maildir/a/inbox/1.", "x"))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := countArchive(ctx, path); !errors.Is(err, context.Canceled) {
		t.Errorf("CountFiles() error = %v, want context.Canceled", err)
	}
}

// archiveClaiming returns an archive whose only member declares the given size but has no content.
// The size limit is checked on the header, so the test needs no large archive.
func archiveClaiming(t *testing.T, size int64) string {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: "maildir/a/inbox/1.", Mode: 0o644, Size: size, Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil { // the tar stream is left unfinished on purpose
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "claiming.tar.gz")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCountFiles_EnforcesEmailSizeLimit(t *testing.T) {
	tests := []struct {
		name         string
		size         int64
		wantTooLarge bool
	}{
		{"member at the limit", maxEmailBytes, false},
		{"member one byte over the limit", maxEmailBytes + 1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := countArchive(t.Context(), archiveClaiming(t, tt.size))

			// Both archives are cut short, so both fail; only the oversized one fails on the limit.
			if err == nil {
				t.Fatal("countFiles() error = nil, want an error")
			}
			if tooLarge := strings.Contains(err.Error(), "email limit"); tooLarge != tt.wantTooLarge {
				t.Errorf("countFiles() error = %v, want size limit error = %v", err, tt.wantTooLarge)
			}
		})
	}
}
