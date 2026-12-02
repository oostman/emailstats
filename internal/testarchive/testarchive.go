// Package testarchive builds small email archives for tests.
package testarchive

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// File is one entry of a test archive. A name ending in "/" becomes a directory.
type File struct{ Name, Content string }

// F returns a File. It exists so callers do not need unkeyed struct literals.
func F(name, content string) File { return File{Name: name, Content: content} }

// Write builds a .tar.gz in a temp dir and returns its path.
func Write(t *testing.T, files ...File) string {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, f := range files {
		hdr := &tar.Header{Name: f.Name, Mode: 0o644, Size: int64(len(f.Content)), Typeflag: tar.TypeReg}
		if strings.HasSuffix(f.Name, "/") {
			hdr = &tar.Header{Name: f.Name, Mode: 0o755, Typeflag: tar.TypeDir}
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if hdr.Typeflag == tar.TypeReg {
			if _, err := tw.Write([]byte(f.Content)); err != nil {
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
	return path
}

// Email builds a CRLF message. Copies of one email differ only in messageID and folder.
func Email(messageID, folder, from, subject, body string) string {
	return "Message-ID: <" + messageID + ">\r\n" +
		"Date: Mon, 29 Oct 2001 19:06:38 -0800 (PST)\r\n" +
		"From: " + from + "\r\n" +
		"Subject: " + subject + "\r\n" +
		"X-Folder: " + folder + "\r\n" +
		"\r\n" + body
}
