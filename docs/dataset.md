# Enron Email Dataset: Structure

Source: `enron_mail_20150507.tar.gz` (CMU, 2015 release). Numbers measured by streaming the archive once.

## Files vs emails

The archive holds **517,401 files**, which are copies of **254,459 unique emails**. The unit we count is the email.

- A file is one raw RFC 822 message at `maildir/<mailbox>/<folder>/<n>.`
- The 150 mailboxes belong to Enron employees ("custodians"). Each person's mail is spread over many folders.
- Every folder counts. Mail filed only in `deleted_items`, a project folder or a Lotus Notes view (`all_documents`, `discussion_threads`) is still an email.
- Folders can be nested, for example `maildir/blair-l/deleted_items/_sent_mail/29.` (26,555 files). The folder path is everything between the mailbox and the file name.

## Entries that are not counted as emails

| Entry | Count | Handling |
|---|---|---|
| Directory entries in the archive | 3,500 | Skipped, they are not files |
| Files with no parsable `From` (`<"d@piassick".@enron@enron.com>`, `pep <performance.>`) | 3 | Counted as emails with an unknown sender, left out of sender counts |

Every other file parses as an email: all 517,401 files have `Message-ID`, `Date` and `From` headers, sit under `maildir/`, and are non-empty. There are no attachments or stray files like `.DS_Store`.

## Cleaning needed before comparing emails

The same email is often stored with small byte-level differences, so bodies must be normalized before hashing.

| Difference | Seen in | Cleanup |
|---|---|---|
| Line endings: every file uses CRLF | 517,401 files | Convert CRLF to LF before splitting headers from body |
| Trailing whitespace and trailing blank lines | 699 emails would otherwise be counted twice | Strip trailing whitespace per line, trim the body |
| Quoted-printable bodies (`=` soft line breaks, `=3D`) | 22,399 files | Decode, because the same email can exist both encoded and decoded (a handful more merges) |
| Other transfer encodings | 4 base64, 3 with none | Leave as is |
| Not valid UTF-8 | 90 files | Treat the body as bytes, never assume UTF-8 |
| `X-To`/`X-From` display headers rewritten per mailbox | ~2.2k emails | Leave them out of the identity hash |

The declared charset is `us-ascii` for nearly every file, so the header isn't a reliable guide to the real encoding.

## What is "an email"

An email is identified by a hash of normalized sender + `Date` + `Subject` + cleaned body. `Message-ID` can't be used, because it is unique per file, even for copies.

| Identity rule | Unique emails |
|---|---|
| None (every file) | 517,401 |
| Same mailbox, same content (folder copies removed) | 289,435 |
| Same content in any mailbox (ignoring `Message-ID`, `X-Folder`, `X-Origin`, `X-FileName`) | 257,018 |
| Sender + `Date` + `Subject` + raw body | 255,167 |
| Same, with whitespace normalized | 254,468 |
| **Same, with quoted-printable decoded** (measured with the Go parser) | **254,459** |

Same `From` + `Date` + `Subject` with a different body is a different email (recurring invites).

## Copies per email

| Copies | Emails |
|---|---|
| 1 | 122,834 |
| 2 | 63,034 |
| 3 to 5 | 62,906 |
| 6 to 20 | 5,375 |
| 21 or more (max 107) | 310 |

- 238,461 emails (94%) live in a single mailbox. 162 are in 21 or more (max 97), mostly broadcasts.
- Copies come from folder copies (including the Notes views) and from the sender and recipients each holding one.

## Senders and dates

- 20,323 distinct sender addresses. 3 emails have no usable sender.
- 98,349 emails were sent by a custodian and 156,107 by someone else.
- Dates run mostly 1999 to 2002 (2001: 154k, 2000: 66k, 2002: 29k).
- Some dates are clearly wrong: 292 in 1979, and a few in 2020, 2024, 2043 and 2044.
- About 270 `Date` headers do not parse with Go's `net/mail` (no date, or year 1 to 2), so their sent time is unknown.

This is a sample of 150 mailboxes, not a full mail log, so "top senders" means as seen from these mailboxes.
