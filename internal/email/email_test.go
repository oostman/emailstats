package email_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/oostman/emailstats/internal/email"
)

// msg builds a raw message from header lines and a body, using CRLF unless lf is true.
func msg(lf bool, body string, headers ...string) []byte {
	nl := "\r\n"
	if lf {
		nl = "\n"
	}
	return []byte(strings.Join(headers, nl) + nl + nl + strings.ReplaceAll(body, "\n", nl))
}

var base = []string{
	"Message-ID: <1.JavaMail.evans@thyme>",
	"Date: Wed, 13 Dec 2000 06:34:00 -0800 (PST)",
	"From: Public.Relations@Enron.com",
	"To: all.houston@enron.com",
	"Subject: Ken Lay on CNNfn",
	"X-To: All Enron Houston",
	"X-Folder: \\Greg_Whalley\\All documents",
	"X-Origin: WHALLEY-G",
	"X-FileName: gwhalley.nsf",
}

func with(replace map[string]string, extra ...string) []string {
	var out []string
	for _, h := range base {
		name, _, _ := strings.Cut(h, ":")
		if v, ok := replace[name]; ok {
			if v != "" {
				out = append(out, name+": "+v)
			}
			continue
		}
		out = append(out, h)
	}
	return append(out, extra...)
}

func TestParse_HashIdentity(t *testing.T) {
	const body = "Hello all,\nplease read this.\n"
	original := msg(false, body, base...)

	tests := []struct {
		name string
		raw  []byte
		same bool
	}{
		{"identical copy", original, true},
		{"different Message-ID, X-Folder, X-Origin and X-FileName",
			msg(false, body, with(map[string]string{
				"Message-ID": "<2.JavaMail.evans@thyme>",
				"X-Folder":   "\\Greg_Whalley\\Discussion threads",
				"X-Origin":   "OTHER",
				"X-FileName": "other.nsf",
			})...), true},
		{"rewritten X-To display header", msg(false, body, with(map[string]string{"X-To": "All Enron Houston@ENRON <??SAll Enron Houston@ENRON>"})...), true},
		{"LF instead of CRLF line endings", msg(true, body, base...), true},
		{"trailing whitespace on lines", msg(false, "Hello all,  \nplease read this.\t\n\n\n", base...), true},
		{"sender case differs", msg(false, body, with(map[string]string{"From": "public.relations@enron.com"})...), true},
		{"body quoted-printable encoded", msg(false, "Hello all,\nplease read th=\nis.\n", with(nil, "Content-Transfer-Encoding: quoted-printable")...), true},
		{"quoted-printable declared in capitals", msg(false, "Hello all,\nplease read th=\nis.\n", with(nil, "Content-Transfer-Encoding: QUOTED-PRINTABLE")...), true},
		{"trailing tab inside the body", msg(false, "Hello all,\t\nplease read this.\n", base...), true},
		{"different body, same From, Date and Subject", msg(false, "Date: 11/14/2001\n", base...), false},
		{"different Date", msg(false, body, with(map[string]string{"Date": "Thu, 14 Dec 2000 06:34:00 -0800 (PST)"})...), false},
		{"different Subject", msg(false, body, with(map[string]string{"Subject": "Something else"})...), false},
		{"different sender", msg(false, body, with(map[string]string{"From": "someone.else@enron.com"})...), false},
	}

	want, err := email.Parse(original)
	if err != nil {
		t.Fatalf("Parse(original): %v", err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := email.Parse(tt.raw)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if same := got.Hash == want.Hash; same != tt.same {
				t.Errorf("hash equal = %v, want %v", same, tt.same)
			}
		})
	}
}

func TestParse_Fields(t *testing.T) {
	tests := []struct {
		name        string
		from        string
		date        string
		wantSender  string
		wantSentAt  time.Time
		wantSubject string
	}{
		{"plain address is lowercased", "Kay.Mann@Enron.com", "Mon, 29 Oct 2001 19:06:38 -0800 (PST)", "kay.mann@enron.com",
			time.Date(2001, 10, 29, 19, 6, 38, 0, time.FixedZone("", -8*3600)), "S"},
		{"display name and angle brackets", `"Mann, Kay" <kay.mann@enron.com>`, "Mon, 29 Oct 2001 19:06:38 -0800", "kay.mann@enron.com",
			time.Date(2001, 10, 29, 19, 6, 38, 0, time.FixedZone("", -8*3600)), "S"},
		{"consecutive dots rejected by net/mail", "a..hughes@enron.com", "Mon, 29 Oct 2001 19:06:38 -0800", "a..hughes@enron.com",
			time.Date(2001, 10, 29, 19, 6, 38, 0, time.FixedZone("", -8*3600)), "S"},
		{"mangled gateway address has no sender", `<"d@piassick".@enron@enron.com>`, "Mon, 29 Oct 2001 19:06:38 -0800", "",
			time.Date(2001, 10, 29, 19, 6, 38, 0, time.FixedZone("", -8*3600)), "S"},
		{"missing From", "", "Mon, 29 Oct 2001 19:06:38 -0800", "",
			time.Date(2001, 10, 29, 19, 6, 38, 0, time.FixedZone("", -8*3600)), "S"},
		{"unparsable date is zero", "a@b.com", "not a date", "a@b.com", time.Time{}, "S"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			headers := []string{"Date: " + tt.date, "Subject: S"}
			if tt.from != "" {
				headers = append(headers, "From: "+tt.from)
			}
			got, err := email.Parse(msg(false, "body", headers...))
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if got.Sender != tt.wantSender {
				t.Errorf("Sender = %q, want %q", got.Sender, tt.wantSender)
			}
			if !got.SentAt.Equal(tt.wantSentAt) {
				t.Errorf("SentAt = %v, want %v", got.SentAt, tt.wantSentAt)
			}
			if got.Subject != tt.wantSubject {
				t.Errorf("Subject = %q, want %q", got.Subject, tt.wantSubject)
			}
		})
	}
}

func TestParse_FoldedSubject(t *testing.T) {
	got, err := email.Parse(msg(false, "x", "From: a@b.com", "Subject: first part", "  second part", "Date: x"))
	if err != nil {
		t.Fatal(err)
	}
	if want := "first part second part"; got.Subject != want {
		t.Errorf("Subject = %q, want %q", got.Subject, want)
	}
}

func TestParse_SubjectIsStorable(t *testing.T) {
	tests := []struct {
		name    string
		subject string
		want    string
	}{
		{"invalid UTF-8 bytes are replaced", "caf\xe9 menu", "caf\uFFFD menu"},
		{"NUL bytes are removed", "a\x00b", "ab"},
		{"valid UTF-8 is kept", "Gr\u00fc\u00dfe", "Gr\u00fc\u00dfe"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := email.Parse(msg(false, "x", "From: a@b.com", "Date: x", "Subject: "+tt.subject))
			if err != nil {
				t.Fatal(err)
			}
			if got.Subject != tt.want {
				t.Errorf("Subject = %q, want %q", got.Subject, tt.want)
			}
		})
	}
}

func TestParse_NoHeaders(t *testing.T) {
	for _, raw := range []string{"", "\n\n body only", "not a header line"} {
		if _, err := email.Parse([]byte(raw)); !errors.Is(err, email.ErrNoHeaders) {
			t.Errorf("Parse(%q) error = %v, want ErrNoHeaders", raw, err)
		}
	}
}
