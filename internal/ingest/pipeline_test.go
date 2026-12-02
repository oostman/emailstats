package ingest_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/ingest"
	"github.com/oostman/emailstats/internal/store"
	"github.com/oostman/emailstats/internal/testdb"
)

// rawEmail builds a CRLF message. Copies of one email differ only in messageID and folder.
func rawEmail(messageID, folder, from, subject, body string) string {
	return "Message-ID: <" + messageID + ">\r\n" +
		"Date: Mon, 29 Oct 2001 19:06:38 -0800 (PST)\r\n" +
		"From: " + from + "\r\n" +
		"Subject: " + subject + "\r\n" +
		"X-Folder: " + folder + "\r\n" +
		"\r\n" + body
}

type pool struct{ db *sql.DB }

func (p pool) DB() *sql.DB { return p.db }

func TestProcess_DeduplicatesAcrossFolders(t *testing.T) {
	ctx := context.Background()
	db := testdb.New(t, store.Migrate)
	s := store.New(pool{db})
	srcID, err := s.EnsureSource(ctx, "file:///test")
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.StartRun(ctx, srcID, false, time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	src := writeArchive(t,
		archiveFile{"maildir/", ""},
		archiveFile{"maildir/kay/", ""},
		archiveFile{"maildir/kay/inbox/1.", rawEmail("1", `\kay\Inbox`, "Kay.Mann@enron.com", "Contract", "Please sign.\r\n")},
		archiveFile{"maildir/kay/all_documents/9.", rawEmail("2", `\kay\All documents`, "kay.mann@enron.com", "Contract", "Please sign.  \r\n\r\n")},
		archiveFile{"maildir/vince/inbox/1.", rawEmail("3", `\vince\Inbox`, "kay.mann@enron.com", "Contract", "Please sign.\r\n")},
		archiveFile{"maildir/vince/inbox/2.", rawEmail("4", `\vince\Inbox`, "vince@enron.com", "Hello", "Different email.\r\n")},
		archiveFile{"maildir/vince/inbox/3.", "this is not an email"},
	)

	var (
		mu      sync.Mutex
		batches []ingest.BatchStats
	)
	err = ingest.Process(ctx, src, s, run, srcID, ingest.Options{
		Workers:   3,
		BatchSize: 2,
		OnBatch: func(b ingest.BatchStats) {
			mu.Lock()
			defer mu.Unlock()
			batches = append(batches, b)
		},
	})
	if err != nil {
		t.Fatalf("Process() error = %v", err)
	}

	r, err := s.LatestRun(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if r.FilesProcessed != 5 || r.Skipped != 1 {
		t.Errorf("FilesProcessed/Skipped = %d/%d, want 5/1", r.FilesProcessed, r.Skipped)
	}
	if n, _ := s.UniqueEmails(ctx); n != 2 {
		t.Errorf("UniqueEmails() = %d, want 2", n)
	}
	top, _ := s.TopSenders(ctx, 10)
	want := []store.SenderCount{{Sender: "kay.mann@enron.com", Emails: 1}, {Sender: "vince@enron.com", Emails: 1}}
	if !reflect.DeepEqual(top, want) {
		t.Errorf("TopSenders() = %v, want %v", top, want)
	}

	var files, skipped int
	var inserted int64
	for _, b := range batches {
		files += b.Files
		skipped += b.Skipped
		inserted += b.Inserted
	}
	if files != 5 || skipped != 1 || inserted != 2 || len(batches) != 3 {
		t.Errorf("batch totals files/skipped/inserted/count = %d/%d/%d/%d, want 5/1/2/3", files, skipped, inserted, len(batches))
	}

	// A second pass over the same archive is a retry: it must not count anything twice.
	if err := ingest.Process(ctx, src, s, run, srcID, ingest.Options{Workers: 2, BatchSize: 10}); err != nil {
		t.Fatalf("second Process() error = %v", err)
	}
	if n, _ := s.UniqueEmails(ctx); n != 2 {
		t.Errorf("UniqueEmails() after retry = %d, want 2", n)
	}
	top, _ = s.TopSenders(ctx, 10)
	if !reflect.DeepEqual(top, want) {
		t.Errorf("TopSenders() after retry = %v, want %v", top, want)
	}
}

func TestProcess_ReturnsErrRunLostWhenRunWasTakenOver(t *testing.T) {
	ctx := context.Background()
	db := testdb.New(t, store.Migrate)
	s := store.New(pool{db})
	srcID, _ := s.EnsureSource(ctx, "file:///test")
	run, err := s.StartRun(ctx, srcID, false, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.FailRun(ctx, run, "taken over"); err != nil {
		t.Fatal(err)
	}
	src := writeArchive(t, archiveFile{"maildir/a/inbox/1.", rawEmail("1", "f", "a@enron.com", "S", "b")})

	err = ingest.Process(ctx, src, s, run, srcID, ingest.Options{Workers: 2, BatchSize: 1})

	if !errors.Is(err, store.ErrRunLost) {
		t.Errorf("Process() error = %v, want ErrRunLost", err)
	}
}

type failingWriter struct{ err error }

func (f failingWriter) InsertBatch(context.Context, int64, int64, []store.Item, int, int) (int64, error) {
	return 0, f.err
}

func TestProcess_Errors(t *testing.T) {
	boom := errors.New("database down")
	var many []archiveFile
	for i := range 200 {
		many = append(many, archiveFile{fmt.Sprintf("maildir/a/inbox/%d.", i), rawEmail(fmt.Sprint(i), "f", "a@enron.com", fmt.Sprint("S", i), "b")})
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name    string
		ctx     context.Context
		src     ingest.Source
		writer  ingest.BatchWriter
		wantErr error
	}{
		{"writer error stops the pipeline", context.Background(), writeArchive(t, many...), failingWriter{boom}, boom},
		{"canceled context stops the pipeline", canceled, writeArchive(t, many...), failingWriter{nil}, context.Canceled},
		{"unreadable archive", context.Background(), ingest.FileSource{Path: "/nonexistent/enron.tar.gz"}, failingWriter{nil}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				done <- ingest.Process(tt.ctx, tt.src, tt.writer, 1, 1, ingest.Options{Workers: 2, BatchSize: 5})
			}()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("Process() error = nil, want an error")
				}
				if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
					t.Errorf("Process() error = %v, want %v", err, tt.wantErr)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Process did not return")
			}
		})
	}
}
