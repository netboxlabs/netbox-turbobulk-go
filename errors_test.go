package turbobulk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/netboxlabs/netbox-turbobulk-go/internal/testutil"
)

func TestAllErrorsUnwrapToSentinel(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
	}{
		{"auth", &AuthError{StatusCode: 403, Detail: "nope"}},
		{"jobFailed", &JobFailedError{Msg: "boom"}},
		{"validation", &ValidationError{Msg: "bad"}},
		{"connection", &ConnectionError{Op: "get", Err: errors.New("dial")}},
		{"http", &HTTPError{StatusCode: 500, Status: "500 Internal Server Error"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !errors.Is(tc.err, ErrTurboBulk) {
				t.Errorf("errors.Is(%T, ErrTurboBulk) = false, want true", tc.err)
			}
			if tc.err.Error() == "" {
				t.Error("Error() returned empty string")
			}
		})
	}
}

// TestSentinelMessageIsDescriptive pins that the sentinel says something. It was
// errors.New("turbobulk") — the package name and nothing else, which tells a
// reader looking at it in a debugger or on pkg.go.dev nothing at all. Every
// standard-library sentinel is "pkg: description": "os: process already
// finished", "gzip: invalid checksum", "http: connection has been hijacked".
func TestSentinelMessageIsDescriptive(t *testing.T) {
	t.Parallel()
	const prefix = "turbobulk: "
	got := ErrTurboBulk.Error()

	if !strings.HasPrefix(got, prefix) {
		t.Errorf("ErrTurboBulk = %q, want a %q prefix", got, prefix)
	}
	if desc := strings.TrimPrefix(got, prefix); desc == "" {
		t.Errorf("ErrTurboBulk = %q, want a description after the prefix", got)
	}
	// The sentinel is only ever an errors.Is target, so its own text never
	// reaches an error string. That is exactly why it went unnoticed, and why
	// this test exists rather than relying on another assertion catching it.
	if strings.HasSuffix(got, ".") {
		t.Errorf("ErrTurboBulk = %q, want no trailing punctuation", got)
	}
}

// TestSentinelTextDoesNotLeakIntoErrorStrings documents the property the test
// above alludes to: ErrTurboBulk is reported by Unwrap, not embedded in any
// message, so changing its text cannot change what callers see printed.
func TestSentinelTextDoesNotLeakIntoErrorStrings(t *testing.T) {
	t.Parallel()
	cases := []error{
		&AuthError{StatusCode: 401},
		&JobFailedError{Msg: "turbobulk: job failed: boom"},
		&ValidationError{Msg: "turbobulk: bad input"},
		&ConnectionError{Op: "get", Err: errors.New("dial")},
		&HTTPError{StatusCode: 500, Status: "500 Internal Server Error"},
	}
	for _, err := range cases {
		if strings.Contains(err.Error(), "client error") {
			t.Errorf("%T.Error() = %q, contains the sentinel's own description", err, err)
		}
		if !errors.Is(err, ErrTurboBulk) {
			t.Errorf("%T does not unwrap to the sentinel", err)
		}
	}
}

// TestAllErrorMessagesArePackagePrefixed pins the invariant that every error
// this package produces names the package in its message. Without it a bare
// server string like "unknown error" reaches a log line with nothing to say
// where it came from. AuthError builds its prefix in Error(); the other four
// carry it in the message they are constructed with, so this test asserts the
// observable result rather than either mechanism.
func TestAllErrorMessagesArePackagePrefixed(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
	}{
		{"auth", &AuthError{StatusCode: 403, Detail: "nope", Hint: "use a v2 token"}},
		{"authNoDetail", &AuthError{StatusCode: 401}},
		{"jobFailed", &JobFailedError{Msg: "turbobulk: job failed: unknown error"}},
		{"validation", &ValidationError{Msg: "turbobulk: data file not found: /x"}},
		{"connection", &ConnectionError{Op: "load", Err: errors.New("dial")}},
		{"http", &HTTPError{StatusCode: 500, Status: "500 Internal Server Error"}},
		{"httpWithBody", &HTTPError{StatusCode: 500, Status: "500 Internal Server Error", Body: []byte("boom")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.Error(); !strings.HasPrefix(got, "turbobulk: ") {
				t.Errorf("%T.Error() = %q, want a \"turbobulk: \" prefix", tc.err, got)
			}
		})
	}
}

// TestValidationErrorUnwrapsCause covers the Err field. Without it a
// ValidationError was a dead end: the cause was formatted into Msg and then
// dropped, so a caller had nothing to branch on but the message text.
func TestValidationErrorUnwrapsCause(t *testing.T) {
	t.Parallel()
	err := &ValidationError{Msg: "turbobulk: opening data file", Err: fs.ErrNotExist}

	if !errors.Is(err, ErrTurboBulk) {
		t.Error("errors.Is(err, ErrTurboBulk) = false, want true")
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Error("errors.Is(err, fs.ErrNotExist) = false, want true")
	}
	if got, want := err.Error(), "turbobulk: opening data file: file does not exist"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

// TestValidationErrorWithoutCause pins the nil-Err path. Unwrap must not
// return a nil element: errors.Is and errors.As treat a nil in the chain as a
// live match target, so errors.Is(err, nil) would start reporting true.
func TestValidationErrorWithoutCause(t *testing.T) {
	t.Parallel()
	err := &ValidationError{Msg: "turbobulk: API token required"}

	if !errors.Is(err, ErrTurboBulk) {
		t.Error("errors.Is(err, ErrTurboBulk) = false, want true")
	}
	if got := err.Error(); got != "turbobulk: API token required" {
		t.Errorf("Error() = %q, want the bare message", got)
	}
	for _, e := range err.Unwrap() {
		if e == nil {
			t.Error("Unwrap() contains a nil element")
		}
	}
	//nolint:errorlint // deliberately probing errors.Is against a nil target
	if errors.Is(err, nil) {
		t.Error("errors.Is(err, nil) = true, want false")
	}
}

// TestLoadMissingFileIsDistinguishable is the end-to-end form of the same
// point, and the reason the Err field exists: a caller must be able to tell a
// missing data file from one it is not permitted to read, without matching on
// message text.
func TestLoadMissingFileIsDistinguishable(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	missing := filepath.Join(dir, "absent.jsonl")

	unreadable := filepath.Join(dir, "unreadable.jsonl")
	if err := os.WriteFile(unreadable, []byte("{}\n"), 0o000); err != nil {
		t.Fatalf("write unreadable file: %v", err)
	}

	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("server received %s %s, want no request at all", r.Method, r.URL.Path)
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	t.Run("missing", func(t *testing.T) {
		_, err := c.Load(context.Background(), "dcim.site", missing)

		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Fatalf("error is %T, want *ValidationError: %v", err, err)
		}
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("errors.Is(err, fs.ErrNotExist) = false, want true: %v", err)
		}
		if errors.Is(err, fs.ErrPermission) {
			t.Errorf("a missing file reported as a permission error: %v", err)
		}
		var pe *fs.PathError
		if !errors.As(err, &pe) {
			t.Fatalf("errors.As(err, **fs.PathError) = false: %v", err)
		}
		if pe.Path != missing {
			t.Errorf("PathError.Path = %q, want %q", pe.Path, missing)
		}
	})

	t.Run("unreadable", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root, which can read a 0o000 file")
		}
		_, err := c.Load(context.Background(), "dcim.site", unreadable)

		if !errors.Is(err, fs.ErrPermission) {
			t.Errorf("errors.Is(err, fs.ErrPermission) = false, want true: %v", err)
		}
		// The old message asserted "data file not found" for every open
		// failure, which was simply wrong here.
		if errors.Is(err, fs.ErrNotExist) {
			t.Errorf("an unreadable file reported as missing: %v", err)
		}
	})
}

// TestValidationErrorUnwrapsEncodingFailures covers the other three sites that
// used to format a cause into Msg and drop it, so a *json.SyntaxError from a
// malformed response body is now reachable with errors.As.
func TestValidationErrorUnwrapsEncodingFailures(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"job_id": not valid json`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.JobStatus(context.Background(), "j1")

	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("error is %T, want *ValidationError: %v", err, err)
	}
	var se *json.SyntaxError
	if !errors.As(err, &se) {
		t.Fatalf("errors.As(err, **json.SyntaxError) = false: %v", err)
	}
	if !strings.Contains(err.Error(), "turbobulk: decoding response") {
		t.Errorf("error = %q, want it to say what failed", err)
	}
}

// TestErrorStringsAreSingleLine pins the rule mechanically, with adversarial
// content in every field this package interpolates from somewhere else.
//
// "Error strings should not be capitalized (unless beginning with proper nouns
// or acronyms) or end with punctuation, since they are usually printed following
// other context" — https://go.dev/wiki/CodeReviewComments#error-strings. A
// newline is the same problem in a worse form: it splits one error across two
// log lines, so the second half arrives with no context at all.
//
// The server is the source of most of this text and is under no obligation to
// keep it on one line — a Django traceback, pretty-printed JSON, an HTML error
// page. Only the newline and trailing-punctuation halves are checked here;
// capitalization is not, because the rule's proper-noun exception legitimately
// applies to several of this package's messages ("NetBox URL required", "API
// token required", "HTTP 500", "ContentType not found") and a heuristic would
// just encode an allowlist restating the code. Those are asserted individually
// below.
func TestErrorStringsAreSingleLine(t *testing.T) {
	t.Parallel()
	multiline := "boom\n\nTraceback (most recent call last):\n  File \"x.py\"\r\n    raise"

	cases := []struct {
		name string
		err  error
	}{
		{"auth detail", &AuthError{StatusCode: 403, Detail: multiline}},
		{"auth hint", &AuthError{StatusCode: 403, Detail: "nope", Hint: "line one\nline two"}},
		{"auth both multiline", &AuthError{StatusCode: 401, Detail: multiline, Hint: multiline}},
		{"http body", &HTTPError{StatusCode: 500, Status: "500 Internal Server Error", Body: []byte(multiline)}},
		{"http html body", &HTTPError{
			StatusCode: 502,
			Status:     "502 Bad Gateway",
			Body:       []byte("<html>\n<head><title>502</title></head>\n<body>\n<h1>oops</h1>\n</body>\n</html>"),
		}},
		{"job failed", &JobFailedError{Msg: "turbobulk: job failed: " + collapseSpace(multiline)}},
		{"validation wrapping a multiline cause", &ValidationError{
			Msg: "turbobulk: decoding response",
			Err: errors.New(multiline),
		}},
		{"connection wrapping a multiline cause", &ConnectionError{
			Op:  "polling job j1",
			Err: errors.New(multiline),
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.err.Error()
			if strings.ContainsAny(got, "\n\r") {
				t.Errorf("Error() contains a line break: %q", got)
			}
			if strings.HasSuffix(got, ".") || strings.HasSuffix(got, "!") || strings.HasSuffix(got, ":") {
				t.Errorf("Error() ends with punctuation: %q", got)
			}
		})
	}
}

// TestErrorStringsAreNotCapitalized covers the messages this package authors
// itself, which the rule's proper-noun exception does not excuse.
func TestErrorStringsAreNotCapitalized(t *testing.T) {
	t.Parallel()
	t.Run("auth", func(t *testing.T) {
		got := (&AuthError{StatusCode: 401}).Error()
		if want := "turbobulk: 401 authentication failed"; got != want {
			t.Errorf("Error() = %q, want %q", got, want)
		}
	})

	t.Run("auth with detail and hint stays one line", func(t *testing.T) {
		got := (&AuthError{
			StatusCode: 403,
			Detail:     "Invalid token",
			Hint:       `token does not start with "nbt_"`,
		}).Error()
		want := `turbobulk: 403 authentication failed: Invalid token (hint: token does not start with "nbt_")`
		if got != want {
			t.Errorf("Error() = %q, want %q", got, want)
		}
	})

	t.Run("job failure fallback", func(t *testing.T) {
		jf := waitForJobFailure(t, `{"job_id":"j1","status":"errored"}`)
		if want := "turbobulk: job failed: unknown error"; jf.Error() != want {
			t.Errorf("Error() = %q, want %q", jf.Error(), want)
		}
	})
}

func TestCollapseSpace(t *testing.T) {
	t.Parallel()
	cases := []struct{ in, want string }{
		{"", ""},
		{"already one line", "already one line"},
		{"two\nlines", "two lines"},
		{"crlf\r\nhere", "crlf here"},
		{"blank\n\n\nlines", "blank lines"},
		{"  leading and trailing  ", "leading and trailing"},
		{"tabs\t\tand   spaces", "tabs and spaces"},
		{"\n\n", ""},
		// Non-ASCII whitespace counts too: strings.Fields splits on
		// unicode.IsSpace, so NEL (U+0085) and the ideographic space
		// (U+3000) collapse as well. Written as escapes because both are
		// invisible in source.
		{"nel\u0085sep", "nel sep"},
		{"ideo\u3000graphic", "ideo graphic"},
		// Multi-byte content must survive intact.
		{"héllo\nwörld", "héllo wörld"},
	}
	for _, tc := range cases {
		if got := collapseSpace(tc.in); got != tc.want {
			t.Errorf("collapseSpace(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestHTTPErrorBodyStaysVerbatimOnTheField pins that collapsing is a
// presentation concern only: the raw bytes remain available for a caller that
// wants to parse or print them in full.
func TestHTTPErrorBodyStaysVerbatimOnTheField(t *testing.T) {
	t.Parallel()
	raw := "{\n  \"detail\": \"nope\"\n}"
	err := &HTTPError{StatusCode: 400, Status: "400 Bad Request", Body: []byte(raw)}

	if string(err.Body) != raw {
		t.Errorf("Body = %q, want the bytes unchanged", err.Body)
	}
	if strings.ContainsAny(err.Error(), "\n\r") {
		t.Errorf("Error() = %q, want one line", err.Error())
	}
}

func TestErrorsAsSpecificTypes(t *testing.T) {
	t.Parallel()
	var wrapped error = fmt.Errorf("context: %w", &AuthError{StatusCode: 401, Detail: "bad token"})

	var authErr *AuthError
	if !errors.As(wrapped, &authErr) {
		t.Fatal("errors.As did not match *AuthError")
	}
	if authErr.StatusCode != 401 {
		t.Errorf("StatusCode = %d, want 401", authErr.StatusCode)
	}

	var jobErr *JobFailedError
	if errors.As(wrapped, &jobErr) {
		t.Error("errors.As matched *JobFailedError on an *AuthError")
	}
}

func TestConnectionErrorUnwrapsTransportError(t *testing.T) {
	t.Parallel()
	err := &ConnectionError{Op: "poll", Err: context.DeadlineExceeded}

	if !errors.Is(err, ErrTurboBulk) {
		t.Error("errors.Is(err, ErrTurboBulk) = false, want true")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Error("errors.Is(err, context.DeadlineExceeded) = false, want true")
	}
}

func TestAuthErrorIncludesHint(t *testing.T) {
	t.Parallel()
	err := &AuthError{StatusCode: 403, Detail: "Invalid v1 token", Hint: "use nbt_ prefix"}
	got := err.Error()
	for _, want := range []string{"403", "Invalid v1 token", "use nbt_ prefix"} {
		if !strings.Contains(got, want) {
			t.Errorf("Error() = %q, missing %q", got, want)
		}
	}
}

func TestJobFailedErrorCarriesResult(t *testing.T) {
	t.Parallel()
	res := &JobResult{JobID: "abc", Status: "errored"}
	err := &JobFailedError{Msg: "job failed", Result: res}
	if err.Result.JobID != "abc" {
		t.Errorf("Result.JobID = %q, want %q", err.Result.JobID, "abc")
	}
}

func TestHTTPErrorBodyShortNotTruncated(t *testing.T) {
	t.Parallel()
	body := "short body text"
	err := &HTTPError{StatusCode: 400, Status: "400 Bad Request", Body: []byte(body)}
	got := err.Error()
	if !strings.Contains(got, body) {
		t.Errorf("Error() = %q, want body %q present", got, body)
	}
	if strings.Contains(got, "...") {
		t.Errorf("Error() = %q, want no ellipsis for a short body", got)
	}
}

func TestHTTPErrorBodyOverLimitTruncated(t *testing.T) {
	t.Parallel()
	body := strings.Repeat("x", 600)
	err := &HTTPError{StatusCode: 500, Status: "500 Internal Server Error", Body: []byte(body)}
	got := err.Error()
	if !strings.HasSuffix(got, "...") {
		t.Errorf("Error() = %q, want body truncated with an ellipsis suffix", got)
	}
	if strings.Contains(got, body) {
		t.Error("Error() contains the full untruncated body")
	}
}

func TestTruncateBoundary(t *testing.T) {
	t.Parallel()
	exactly512 := strings.Repeat("a", 512)
	if got := truncate(exactly512, 512); got != exactly512 {
		t.Errorf("truncate(<512 bytes>, 512) = %q, want the input unchanged", got)
	}

	over513 := strings.Repeat("a", 513)
	want := strings.Repeat("a", 512) + "..."
	if got := truncate(over513, 512); got != want {
		t.Errorf("truncate(<513 bytes>, 512) = %q, want %q", got, want)
	}
}

func TestTruncateIsRuneAware(t *testing.T) {
	t.Parallel()
	// "é" is a two-byte UTF-8 sequence (0xC3 0xA9). Positioning it so its
	// first byte lands at index 511 puts its continuation byte exactly at
	// the n=512 cut point, which would split the rune if truncate cut on a
	// raw byte index instead of backing up to a rune boundary.
	s := strings.Repeat("a", 511) + "é" + strings.Repeat("b", 100)

	got := truncate(s, 512)

	if !utf8.ValidString(got) {
		t.Errorf("truncate(%q, 512) = %q, want valid UTF-8", s, got)
	}
	if !strings.HasSuffix(got, "...") {
		t.Errorf("truncate(%q, 512) = %q, want an ellipsis suffix", s, got)
	}
}
