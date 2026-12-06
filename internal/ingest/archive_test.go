package ingest

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/oostman/emailstats/internal/testarchive"
)

func countFiles(ctx context.Context, src Source) (int64, error) {
	raw, release, err := openArchive(ctx, src)
	if err != nil {
		return 0, err
	}
	defer release()
	n, _, err := countAndHashArchive(ctx, raw)
	return n, err
}

func TestCountFiles(t *testing.T) {
	tests := []struct {
		name  string
		files []testarchive.File
		want  int64
	}{
		{"empty archive", nil, 0},
		{"only directories", []testarchive.File{testarchive.F("maildir/", ""), testarchive.F("maildir/a/", "")}, 0},
		{"files and directories", []testarchive.File{
			testarchive.F("maildir/", ""),
			testarchive.F("maildir/a/", ""),
			testarchive.F("maildir/a/inbox/1.", "x"),
			testarchive.F("maildir/a/inbox/2.", "y"),
			testarchive.F("maildir/b/sent/1.", ""),
		}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := FileSource{Path: testarchive.Write(t, tt.files...)}
			got, err := countFiles(t.Context(), src)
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
		src  Source
	}{
		{"missing file", FileSource{Path: filepath.Join(t.TempDir(), "nope.tar.gz")}},
		{"not a gzip stream", FileSource{Path: notGzip}},
		{"absolute member path", FileSource{Path: testarchive.Write(t, testarchive.F("/message", "email"))}},
		{"member escapes archive root", FileSource{Path: testarchive.Write(t, testarchive.F("mail/../../message", "email"))}},
		{"member named dot", FileSource{Path: testarchive.Write(t, testarchive.F(".", "email"))}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := countFiles(t.Context(), tt.src); err == nil {
				t.Error("CountFiles() error = nil, want an error")
			}
		})
	}
}

func TestCountFiles_RejectsCorruptGzipTrailer(t *testing.T) {
	src := FileSource{Path: testarchive.Write(t, testarchive.F("maildir/a/inbox/1.", "x"))}
	data, err := os.ReadFile(src.Path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-8] ^= 0xff // the CRC32 sits in the last 8 bytes of a gzip stream
	if err := os.WriteFile(src.Path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := countFiles(t.Context(), src); err == nil {
		t.Error("CountFiles() error = nil, want a checksum error")
	}
}

func TestCountFiles_StopsWhenContextCanceled(t *testing.T) {
	src := FileSource{Path: testarchive.Write(t, testarchive.F("maildir/a/inbox/1.", "x"))}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := countFiles(ctx, src); !errors.Is(err, context.Canceled) {
		t.Errorf("CountFiles() error = %v, want context.Canceled", err)
	}
}

// archiveClaiming returns an archive whose only member declares the given size but has no content.
// The size limit is checked on the header, so the test needs no large archive.
func archiveClaiming(t *testing.T, size int64) FileSource {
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
	return FileSource{Path: path}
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
			_, err := countFiles(t.Context(), archiveClaiming(t, tt.size))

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

func TestCountAndHashArchive_HashesTheCompressedArchive(t *testing.T) {
	path := testarchive.Write(t, testarchive.F("maildir/a/inbox/1.", "x"), testarchive.F("maildir/a/inbox/2.", "y"))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	n, hash, err := countAndHashArchive(t.Context(), bytes.NewReader(data))

	if err != nil || n != 2 {
		t.Fatalf("countAndHashArchive() = %d, %v; want 2 files", n, err)
	}
	if want := sha256.Sum256(data); hash != want {
		t.Errorf("hash = %x, want the SHA-256 of the archive file %x", hash, want)
	}
}
