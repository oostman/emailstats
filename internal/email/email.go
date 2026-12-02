// Package email parses a raw RFC 822 email message and derives the identity hash used for deduplication.
package email

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"mime/quotedprintable"
	"net/mail"
	"regexp"
	"strings"
	"time"
)

// ErrNoHeaders is returned when the input does not look like an email at all.
var ErrNoHeaders = errors.New("email: no headers found")

// Email holds the fields we keep for a unique email.
type Email struct {
	// Hash identifies the email: sha256 over sender, Date, Subject and the cleaned body.
	Hash [sha256.Size]byte
	// Sender is the lowercased From address, empty if it could not be parsed.
	Sender  string
	SentAt  time.Time // zero if the Date header could not be parsed
	Subject string
}

// Parse extracts the identity fields from a raw message.
//
// Copies of the same email differ in line endings, trailing whitespace and
// quoted-printable encoding, so the body is cleaned before hashing. Headers
// that are rewritten per mailbox (Message-ID, X-Folder, X-To, ...) are not
// part of the hash.
func Parse(raw []byte) (Email, error) {
	text := bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n"))
	headerBlock, body, _ := bytes.Cut(text, []byte("\n\n"))
	headers := parseHeaders(headerBlock)
	if len(headers) == 0 {
		return Email{}, ErrNoHeaders
	}

	date := headers["date"]
	subject := storable(headers["subject"])
	sender := storable(parseSender(headers["from"]))

	cleaned := cleanBody(body, strings.EqualFold(headers["content-transfer-encoding"], "quoted-printable"))

	h := sha256.New()
	for _, part := range [][]byte{[]byte(sender), []byte(date), []byte(subject), cleaned} {
		h.Write(part)
		h.Write([]byte{0})
	}
	e := Email{Sender: sender, Subject: subject}
	copy(e.Hash[:], h.Sum(nil))
	if t, err := mail.ParseDate(date); err == nil {
		e.SentAt = t
	}
	return e, nil
}

// storable makes a string safe for a Postgres text column: valid UTF-8 and no NUL bytes.
func storable(s string) string {
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "\uFFFD")
}

// parseHeaders returns the first value of each header, lowercase keyed, with folded lines joined.
func parseHeaders(block []byte) map[string]string {
	headers := make(map[string]string)
	var key string
	for _, line := range strings.Split(string(block), "\n") {
		if line == "" {
			continue
		}
		if (line[0] == ' ' || line[0] == '\t') && key != "" {
			headers[key] += " " + strings.TrimSpace(line)
			continue
		}
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			key = ""
			continue
		}
		key = strings.ToLower(strings.TrimSpace(name))
		if _, seen := headers[key]; seen {
			key = ""
			continue
		}
		headers[key] = strings.TrimSpace(value)
	}
	return headers
}

var addrLike = regexp.MustCompile(`[^\s<>"(),;:]+@[^\s<>"(),;:]+`)

// parseSender returns the lowercased first address of a From header.
// Some addresses in the data have consecutive dots, which net/mail rejects, so we
// fall back to a lenient match. Mangled addresses such as `<"x".@enron@enron.com>` yield "".
func parseSender(from string) string {
	if from == "" {
		return ""
	}
	if list, err := mail.ParseAddressList(from); err == nil && len(list) > 0 {
		return strings.ToLower(list[0].Address)
	}
	if strings.Contains(from, `".@`) {
		return ""
	}
	if m := addrLike.FindString(from); m != "" {
		return strings.ToLower(strings.TrimRight(m, "."))
	}
	return ""
}

// cleanBody decodes quoted-printable when declared, strips trailing whitespace per line and trims the body.
func cleanBody(body []byte, quotedPrintable bool) []byte {
	if quotedPrintable {
		if decoded, err := io.ReadAll(quotedprintable.NewReader(bytes.NewReader(body))); err == nil {
			body = bytes.ReplaceAll(decoded, []byte("\r\n"), []byte("\n"))
		}
	}
	lines := bytes.Split(body, []byte("\n"))
	for i, l := range lines {
		lines[i] = bytes.TrimRight(l, " \t\r")
	}
	return bytes.TrimSpace(bytes.Join(lines, []byte("\n")))
}
