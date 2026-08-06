package turbobulk

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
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
