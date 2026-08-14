package turbobulk

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// ErrTurboBulk is the sentinel that every error produced by this package
// unwraps to. It answers "did this come from the client?" —
// errors.Is(err, ErrTurboBulk) matches any error this package returns, while
// errors.As reaches a specific type. It serves the purpose the Python client's
// TurboBulkError base class did.
//
// The name repeats the package, reading as turbobulk.ErrTurboBulk. That was
// weighed and deliberately kept, so it does not need re-litigating. The standard
// library has no equivalent construct to borrow a name from: its sentinels name a
// condition (fs.ErrNotExist, sql.ErrNoRows) because no standard-library package
// offers a "came from me" matcher at all. The obvious alternative, a bare Err,
// appears nowhere in GOROOT's exported surface either. With nothing to cite in
// favour of a replacement, the existing name stays rather than churning every
// caller toward one that is no better supported.
var ErrTurboBulk = errors.New("turbobulk: client error")

// AuthError reports an authentication or authorization failure (HTTP 401/403).
// Hint carries the v2-token format guidance when the configured token does not
// look like a v2 token.
type AuthError struct {
	StatusCode int
	Detail     string
	Hint       string
}

// Error implements the error interface for AuthError.
func (e *AuthError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "turbobulk: %d authentication failed", e.StatusCode)
	if e.Detail != "" {
		fmt.Fprintf(&b, ": %s", collapseSpace(e.Detail))
	}
	if e.Hint != "" {
		fmt.Fprintf(&b, " (hint: %s)", collapseSpace(e.Hint))
	}
	return b.String()
}

// Unwrap reports ErrTurboBulk so errors.Is matches the package sentinel.
func (e *AuthError) Unwrap() error { return ErrTurboBulk }

// JobFailedError reports a bulk job that finished in the errored or failed
// state. Result holds the full job status response.
type JobFailedError struct {
	Msg    string
	Result *JobResult
}

// Error implements the error interface for JobFailedError.
func (e *JobFailedError) Error() string { return e.Msg }

// Unwrap reports ErrTurboBulk so errors.Is matches the package sentinel.
func (e *JobFailedError) Unwrap() error { return ErrTurboBulk }

// ValidationError reports that a request could not be built or a response
// could not be understood: a dry-run or pre-validation rejection from the
// server, invalid client configuration, a request body that failed to
// encode, or a response that was missing data or did not match the shape an
// endpoint promises.
//
// Err is the underlying cause when the failure came from another package,
// and stays reachable through errors.Is and errors.As. A data file that
// cannot be opened, for instance, carries the *fs.PathError from os.Open, so
// errors.Is(err, fs.ErrNotExist) distinguishes a missing file from one the
// process may not read. Err is nil when the failure originates here, such as
// a required option being absent.
type ValidationError struct {
	Msg string
	Err error
}

// Error implements the error interface for ValidationError. The cause in Err,
// when there is one, is appended to Msg — so Msg should not itself repeat what
// the wrapped error already says.
func (e *ValidationError) Error() string {
	if e.Err == nil {
		return e.Msg
	}
	return e.Msg + ": " + collapseSpace(e.Err.Error())
}

// Unwrap reports ErrTurboBulk and, when set, the underlying cause, so
// errors.Is matches the package sentinel and errors such as fs.ErrNotExist
// alike. Err is omitted rather than returned as a nil element, which
// errors.Is and errors.As would treat as a match target.
func (e *ValidationError) Unwrap() []error {
	if e.Err == nil {
		return []error{ErrTurboBulk}
	}
	return []error{ErrTurboBulk, e.Err}
}

// ConnectionError reports a transport-level failure. Op names the operation
// that failed and Err is the underlying error, which stays reachable through
// errors.Is and errors.As.
type ConnectionError struct {
	Op  string
	Err error
}

// Error implements the error interface for ConnectionError.
func (e *ConnectionError) Error() string {
	return fmt.Sprintf("turbobulk: %s: %s", e.Op, collapseSpace(fmt.Sprint(e.Err)))
}

// Unwrap reports both ErrTurboBulk and the wrapped transport error, so
// errors.Is matches the package sentinel and errors such as
// context.DeadlineExceeded alike.
func (e *ConnectionError) Unwrap() []error { return []error{ErrTurboBulk, e.Err} }

// HTTPError reports a non-2xx response that is not an authentication failure.
type HTTPError struct {
	StatusCode int
	Status     string
	Body       []byte
}

// Error implements the error interface for HTTPError.
func (e *HTTPError) Error() string {
	if len(e.Body) == 0 {
		return fmt.Sprintf("turbobulk: HTTP %s", e.Status)
	}
	return fmt.Sprintf("turbobulk: HTTP %s: %s", e.Status, truncate(collapseSpace(string(e.Body)), 512))
}

// Unwrap reports ErrTurboBulk so errors.Is matches the package sentinel.
func (e *HTTPError) Unwrap() error { return ErrTurboBulk }

// collapseSpace replaces every run of whitespace with a single space and trims
// the ends. It is applied to text this package did not write — a response body,
// a server "detail" field, a job's error message, or a wrapped error's own
// string — before that text goes into an error string.
//
// It normalizes only the rendered message. errors.Is and errors.As traverse
// Unwrap rather than the string, so a wrapped cause stays intact for
// programmatic inspection.
//
// Error strings are printed following other context, so they are expected to be
// a single line ([Go Code Review Comments: error strings]). A server is free to
// answer with multi-line HTML or pretty-printed JSON, which would otherwise
// break the log line the error lands in. The verbatim bytes stay available on
// the error's own field for a caller that wants them.
//
// [Go Code Review Comments: error strings]: https://go.dev/wiki/CodeReviewComments#error-strings
func collapseSpace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// truncate returns s unchanged if it is at most n bytes long, otherwise a
// prefix of at most n bytes followed by an ellipsis. The cut point backs up
// to the nearest preceding UTF-8 rune boundary so a multi-byte character is
// never split, keeping the result valid UTF-8.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "..."
}
