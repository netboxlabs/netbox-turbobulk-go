package turbobulk

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestAllErrorsUnwrapToSentinel(t *testing.T) {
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

// TestAllErrorMessagesArePackagePrefixed pins the invariant that every error
// this package produces names the package in its message. Without it a bare
// server string like "Unknown error" reaches a log line with nothing to say
// where it came from. AuthError builds its prefix in Error(); the other four
// carry it in the message they are constructed with, so this test asserts the
// observable result rather than either mechanism.
func TestAllErrorMessagesArePackagePrefixed(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"auth", &AuthError{StatusCode: 403, Detail: "nope", Hint: "use a v2 token"}},
		{"authNoDetail", &AuthError{StatusCode: 401}},
		{"jobFailed", &JobFailedError{Msg: "turbobulk: job failed: Unknown error"}},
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

func TestErrorsAsSpecificTypes(t *testing.T) {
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
	err := &ConnectionError{Op: "poll", Err: context.DeadlineExceeded}

	if !errors.Is(err, ErrTurboBulk) {
		t.Error("errors.Is(err, ErrTurboBulk) = false, want true")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Error("errors.Is(err, context.DeadlineExceeded) = false, want true")
	}
}

func TestAuthErrorIncludesHint(t *testing.T) {
	err := &AuthError{StatusCode: 403, Detail: "Invalid v1 token", Hint: "use nbt_ prefix"}
	got := err.Error()
	for _, want := range []string{"403", "Invalid v1 token", "use nbt_ prefix"} {
		if !strings.Contains(got, want) {
			t.Errorf("Error() = %q, missing %q", got, want)
		}
	}
}

func TestJobFailedErrorCarriesResult(t *testing.T) {
	res := &JobResult{JobID: "abc", Status: "errored"}
	err := &JobFailedError{Msg: "job failed", Result: res}
	if err.Result.JobID != "abc" {
		t.Errorf("Result.JobID = %q, want %q", err.Result.JobID, "abc")
	}
}

func TestHTTPErrorBodyShortNotTruncated(t *testing.T) {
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
