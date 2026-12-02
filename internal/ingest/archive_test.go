package ingest_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/oostman/emailstats/internal/ingest"
)

// archiveFile describes one entry of a test archive. A name ending in "/" becomes a directory.
type archiveFile struct{ name, content string }

// writeArchive builds a .tar.gz in a temp dir and returns a Source for it.
func writeArchive(t *testing.T, files ...archiveFile) ingest.FileSource {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, f := range files {
		hdr := &tar.Header{Name: f.name, Mode: 0o644, Size: int64(len(f.content)), Typeflag: tar.TypeReg}
		if f.name[len(f.name)-1] == '/' {
			hdr = &tar.Header{Name: f.name, Mode: 0o755, Typeflag: tar.TypeDir}
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if hdr.Typeflag == tar.TypeReg {
			if _, err := tw.Write([]byte(f.content)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "test.tar.gz")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return ingest.FileSource{Path: path}
}

func TestCountFiles(t *testing.T) {
	tests := []struct {
		name  string
		files []archiveFile
		want  int64
	}{
		{"empty archive", nil, 0},
		{"only directories", []archiveFile{{"maildir/", ""}, {"maildir/a/", ""}}, 0},
		{"files and directories", []archiveFile{
			{"maildir/", ""},
			{"maildir/a/", ""},
			{"maildir/a/inbox/1.", "x"},
			{"maildir/a/inbox/2.", "y"},
			{"maildir/b/sent/1.", ""},
		}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := writeArchive(t, tt.files...)
			got, err := ingest.CountFiles(t.Context(), src)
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
		src  ingest.Source
	}{
		{"missing file", ingest.FileSource{Path: filepath.Join(t.TempDir(), "nope.tar.gz")}},
		{"not a gzip stream", ingest.FileSource{Path: notGzip}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := ingest.CountFiles(t.Context(), tt.src); err == nil {
				t.Error("CountFiles() error = nil, want an error")
			}
		})
	}
}

func TestCountFiles_RejectsCorruptGzipTrailer(t *testing.T) {
	src := writeArchive(t, archiveFile{"maildir/a/inbox/1.", "x"})
	data, err := os.ReadFile(src.Path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-8] ^= 0xff // the CRC32 sits in the last 8 bytes of a gzip stream
	if err := os.WriteFile(src.Path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := ingest.CountFiles(t.Context(), src); err == nil {
		t.Error("CountFiles() error = nil, want a checksum error")
	}
}

func TestCountFiles_StopsWhenContextCanceled(t *testing.T) {
	src := writeArchive(t, archiveFile{"maildir/a/inbox/1.", "x"})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ingest.CountFiles(ctx, src); !errors.Is(err, context.Canceled) {
		t.Errorf("CountFiles() error = %v, want context.Canceled", err)
	}
}
