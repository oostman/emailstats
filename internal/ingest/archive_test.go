package ingest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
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
