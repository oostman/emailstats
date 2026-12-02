package email_test

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/oostman/emailstats/internal/email"
)

// TestDataset_UniqueEmails runs the parser over the real archive when ENRON_DATASET_PATH is set.
// It guards the cleaning rules documented in docs/dataset.md.
func TestDataset_UniqueEmails(t *testing.T) {
	path := os.Getenv("ENRON_DATASET_PATH")
	if path == "" {
		t.Skip("ENRON_DATASET_PATH not set")
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}

	var files, noSender int
	seen := make(map[[32]byte]struct{})
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		raw, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		files++
		e, err := email.Parse(raw)
		if err != nil {
			t.Fatalf("%s: %v", hdr.Name, err)
		}
		if e.Sender == "" {
			noSender++
			t.Logf("no sender: %s", hdr.Name)
		}
		seen[e.Hash] = struct{}{}
	}
	t.Logf("files=%d unique=%d noSender=%d", files, len(seen), noSender)

	if files != 517401 {
		t.Errorf("files = %d, want 517401", files)
	}
	if noSender != 3 {
		t.Errorf("files without sender = %d, want 3", noSender)
	}
	if n := len(seen); n != 254459 {
		t.Errorf("unique emails = %d, want 254459", n)
	}
}
