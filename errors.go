package turbobulk

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// Sentinel errors for use with errors.Is. Every error returned by this package
// matches ErrTurboBulk, the equivalent of the Python client's TurboBulkError
// base class.
var (
	// ErrTurboBulk matches any error originating from this package.
	ErrTurboBulk = errors.New("turbobulk")

	// ErrAuthentication matches a rejected or missing API token (401, or a 403
	// NetBox issues for an unusable token).
	ErrAuthentication = errors.New("authentication failed")

	// ErrPermissionDenied matches a 403 for an authenticated user who lacks the
	// NetBox permission an operation needs, or whose token is read-only.
	ErrPermissionDenied = errors.New("permission denied")

	// ErrWritesDisabled matches the 403 TurboBulk returns when the server has
	// enable_writes off. It is a configuration problem, not a credentials one.
	ErrWritesDisabled = errors.New("turbobulk write operations are disabled on the server")

	// ErrJobFailed matches a job that finished in the errored or failed state.
	ErrJobFailed = errors.New("job failed")

	// ErrValidation matches a dry run that reported invalid data.
	ErrValidation = errors.New("validation failed")

	// ErrConnection matches transport-level failures (DNS, TLS, resets,
	// timeouts). The underlying error stays reachable with errors.Is, so
	// context.Canceled and context.DeadlineExceeded remain detectable.
	ErrConnection = errors.New("connection failed")

	// ErrTimeout matches a job wait that exceeded its Timeout.
	ErrTimeout = errors.New("timed out")
)

// Values the server uses in the error_type field of an error response or a
// failed job's error payload. Compare against [APIError.ErrorType],
// [Issue.ErrorType] and [JobFailedError.ErrorType].
const (
	ErrorTypeModelNotFound    = "model_not_found"
	ErrorTypeModelExportOnly  = "model_export_only"
	ErrorTypeModelWriteDenied = "model_write_denied"
	ErrorTypeInvalidFilter    = "invalid_filter"
	ErrorTypeFileUpload       = "file_upload"
	ErrorTypeFileSizeExceeded = "file_size_exceeded"
	ErrorTypeForeignKey       = "foreign_key"
	ErrorTypeUnique           = "unique"
	ErrorTypeNotNull          = "not_null"
	ErrorTypeCheck            = "check"
	ErrorTypeExclusion        = "exclusion"
	ErrorTypeDataType         = "data_type"
	ErrorTypeStringTooLong    = "string_too_long"
	ErrorTypePreValidation    = "pre_validation"
	ErrorTypePermissionDenied = "permission_denied"
	ErrorTypeUnknown          = "unknown"
	// ErrorTypeWritesDisabled is synthesized by this client for the
	// writes-disabled 403; the server reports it only in the detail text.
	ErrorTypeWritesDisabled = "writes_disabled"
)

// v2TokenHint is appended to authentication failures when the configured token
// is not in the NetBox v2 format.
const v2TokenHint = "Hint: your token does not start with 'nbt_'. If you created a v2 token " +
	"(default in NetBox 4.5+), you must use the full token value in the format: " +
	"nbt_<key>.<plaintext>. See: https://github.com/netboxlabs/netbox-turbobulk-public#authentication"

// Error is the general-purpose client error, for configuration mistakes and
// client-side failures such as an unreadable data file. It is the equivalent of
// the Python client's TurboBulkError.
type Error struct {
	Msg string
	Err error
}

func (e *Error) Error() string {
	if e.Msg == "" && e.Err != nil {
		return e.Err.Error()
	}
	if e.Err != nil {
		return e.Msg + ": " + e.Err.Error()
	}
	return e.Msg
}

// Unwrap returns the wrapped error, if any.
func (e *Error) Unwrap() error { return e.Err }

// Is reports whether target is a sentinel this error matches. Sentinels held
// in Err (such as ErrTimeout) are found through Unwrap.
func (e *Error) Is(target error) bool {
	return target == ErrTurboBulk
}

func errorf(format string, args ...any) *Error {
	return &Error{Msg: fmt.Sprintf(format, args...)}
}

func wrapErrorf(err error, format string, args ...any) *Error {
	return &Error{Msg: fmt.Sprintf(format, args...), Err: err}
}

// AuthenticationError is returned when NetBox rejects the API token.
type AuthenticationError struct {
	StatusCode int
	Detail     string
	// Hint carries the v2 token format advice when the configured token does
	// not look like a v2 token.
	Hint string
}

func (e *AuthenticationError) Error() string {
	msg := fmt.Sprintf("%d authentication failed", e.StatusCode)
	if e.Detail != "" {
		msg += ": " + e.Detail
	}
	if e.Hint != "" {
		msg += " (" + e.Hint + ")"
	}
	return msg
}

// Is reports whether target is a sentinel this error matches.
func (e *AuthenticationError) Is(target error) bool {
	return target == ErrTurboBulk || target == ErrAuthentication
}

// PermissionDeniedError is returned when the token authenticated but the user
// may not perform the operation: a missing NetBox permission, a read-only token
// on a write endpoint, or a job that belongs to another user.
type PermissionDeniedError struct {
	StatusCode int
	Detail     string
}

func (e *PermissionDeniedError) Error() string {
	return fmt.Sprintf("%d permission denied: %s", e.StatusCode, e.Detail)
}

// Is reports whether target is a sentinel this error matches.
func (e *PermissionDeniedError) Is(target error) bool {
	return target == ErrTurboBulk || target == ErrPermissionDenied
}

// APIError reports an HTTP error response from NetBox that is not an
// authentication or permission failure: a 400 for a bad request, a 404 for an
// unknown job, a 413 for an oversized upload, a 5xx, and so on.
//
// TurboBulk error bodies carry a machine-readable error_type alongside the
// message; both are decoded when present. Fields holds the whole decoded body
// for anything else the server included.
type APIError struct {
	StatusCode int
	Method     string
	URL        string
	// ErrorType is the server's error_type, one of the ErrorType* constants
	// when the server set one, otherwise "".
	ErrorType string
	// Message is the server's human-readable error text.
	Message string
	// Fields is the decoded JSON body, nil when the body was not a JSON object.
	Fields map[string]json.RawMessage
	// Body holds up to 64 KiB of the raw response body.
	Body string
	// Attempts is how many times the request was sent. Greater than one means
	// the retry policy was exhausted on a transient status.
	Attempts int
}

func (e *APIError) Error() string {
	msg := fmt.Sprintf("%d %s for %s %s", e.StatusCode, statusText(e.StatusCode), e.Method, e.URL)
	if e.Attempts > 1 {
		msg += fmt.Sprintf(" (after %d attempts)", e.Attempts)
	}
	switch {
	case e.ErrorType != "" && e.Message != "":
		msg += fmt.Sprintf(": %s: %s", e.ErrorType, e.Message)
	case e.Message != "":
		msg += ": " + e.Message
	case e.Body != "":
		msg += ": " + e.Body
	}
	return msg
}

// Is reports whether target is a sentinel this error matches.
func (e *APIError) Is(target error) bool {
	switch target {
	case ErrTurboBulk:
		return true
	case ErrWritesDisabled:
		return e.ErrorType == ErrorTypeWritesDisabled
	default:
		return false
	}
}

func statusText(code int) string {
	if text := http.StatusText(code); text != "" {
		return text
	}
	if code >= 500 {
		return "Server Error"
	}
	return "Client Error"
}

// JobFailedError is returned when a bulk job finishes in a failure state. Job
// holds the final job document, including the structured error the server
// reported in Job.Data.Error.
type JobFailedError struct {
	Job *Job
}

func (e *JobFailedError) Error() string {
	return "job failed: " + jobErrorMessage(e.Job)
}

// Is reports whether target is a sentinel this error matches.
func (e *JobFailedError) Is(target error) bool {
	return target == ErrTurboBulk || target == ErrJobFailed
}

// Issue returns the structured error the server reported, or nil.
func (e *JobFailedError) Issue() *Issue {
	if e.Job == nil || e.Job.Data == nil {
		return nil
	}
	return e.Job.Data.Error
}

// ErrorType returns the server's error_type for the failure, or "".
func (e *JobFailedError) ErrorType() string {
	if issue := e.Issue(); issue != nil {
		return issue.ErrorType
	}
	return ""
}

// ValidationError reports a dry run that found invalid data. It is returned by
// [DryRunResult.Err] and [Job.ValidationError].
type ValidationError struct {
	Model    string
	Errors   []Issue
	Warnings []Issue
}

func (e *ValidationError) Error() string {
	msg := "validation failed"
	if e.Model != "" {
		msg += " for " + e.Model
	}
	if len(e.Errors) == 0 {
		return msg
	}
	details := make([]string, 0, len(e.Errors))
	for _, issue := range e.Errors {
		details = append(details, issue.String())
	}
	return fmt.Sprintf("%s (%d error(s)): %s", msg, len(e.Errors), strings.Join(details, "; "))
}

// Is reports whether target is a sentinel this error matches.
func (e *ValidationError) Is(target error) bool {
	return target == ErrTurboBulk || target == ErrValidation
}

// ConnectionError wraps a transport-level failure. The underlying error is
// available via errors.Unwrap, so context.Canceled and
// context.DeadlineExceeded remain detectable with errors.Is.
type ConnectionError struct {
	Method string
	URL    string
	Err    error
	// Attempts is how many times the request was sent.
	Attempts int
}

func (e *ConnectionError) Error() string {
	if e.Attempts > 1 {
		return fmt.Sprintf("%s %s (after %d attempts): %v", e.Method, e.URL, e.Attempts, e.Err)
	}
	return fmt.Sprintf("%s %s: %v", e.Method, e.URL, e.Err)
}

// Unwrap returns the underlying transport error.
func (e *ConnectionError) Unwrap() error { return e.Err }

// Is reports whether target is a sentinel this error matches.
func (e *ConnectionError) Is(target error) bool {
	return target == ErrTurboBulk || target == ErrConnection
}

// Issue is a single error or warning reported by the server: a parsed database
// constraint violation, a pre-validation rule hit, a schema problem, or a plain
// message. The API returns these either as strings or as structured objects;
// both decode into this type, and Raw always holds the original JSON.
type Issue struct {
	ErrorType       string `json:"error_type"`
	Message         string `json:"message"`
	Detail          string `json:"detail"`
	Constraint      string `json:"constraint"`
	Table           string `json:"table"`
	Column          string `json:"column"`
	Field           string `json:"field"`
	Value           string `json:"-"` // decoded from a string or a number
	ReferencedTable string `json:"referenced_table"`
	Suggestion      string `json:"suggestion"`
	// Rule and Severity are set for pre-validation violations.
	Rule     string `json:"rule"`
	Severity string `json:"severity"`
	// Violations holds the per-row findings of a pre-validation summary issue
	// (error_type "pre_validation"). [DryRunResult] flattens them into its
	// Errors and Warnings, so most callers never see the summary itself.
	Violations []Issue `json:"-"`
	// Row identifies the offending input row when the server knows it. It is a
	// string because the server reports it as either a number or a label.
	Row string `json:"-"`

	// Raw is the undecoded JSON for this issue.
	Raw json.RawMessage `json:"-"`
}

// UnmarshalJSON accepts a bare string, a structured object, or any other JSON
// value (retained in Raw).
func (i *Issue) UnmarshalJSON(data []byte) error {
	i.Raw = append(i.Raw[:0], data...)

	var text string
	if err := json.Unmarshal(data, &text); err == nil {
		i.Message = text
		return nil
	}

	type alias Issue
	var decoded struct {
		alias
		Row              json.RawMessage `json:"row"`
		Value            json.RawMessage `json:"value"`
		ValidationResult *struct {
			Violations []Issue `json:"violations"`
		} `json:"validation_result"`
	}
	// A type mismatch on one key still leaves every other key decoded.
	if err := json.Unmarshal(data, &decoded); err == nil || partialDecode(data, err) {
		raw := i.Raw
		*i = Issue(decoded.alias)
		i.Raw = raw
		i.Row = rawScalarString(decoded.Row)
		i.Value = rawScalarString(decoded.Value)
		if decoded.ValidationResult != nil {
			for _, v := range decoded.ValidationResult.Violations {
				if v.ErrorType == "" {
					v.ErrorType = i.ErrorType
				}
				i.Violations = append(i.Violations, v)
			}
		}
		return nil
	}

	// Unknown shape (number, array, ...): keep the raw JSON as the message so
	// no information is lost.
	i.Message = string(data)
	return nil
}

// partialDecode reports whether err is a type mismatch on one field, after
// which encoding/json has still populated every other field of the target.
// Syntax errors and non-object input are not partial.
func partialDecode(data []byte, err error) bool {
	var typeErr *json.UnmarshalTypeError
	if !errors.As(err, &typeErr) {
		return false
	}
	// Only an object can be partially decoded; a bare scalar or array is a
	// different shape altogether and is kept raw by the caller.
	trimmed := bytes.TrimLeft(data, " \t\r\n")
	return len(trimmed) > 0 && trimmed[0] == '{'
}

// rawScalarString renders a JSON string or number as text.
func rawScalarString(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var n json.Number
	if err := json.Unmarshal(raw, &n); err == nil {
		return n.String()
	}
	return string(raw)
}

// String returns a human-readable rendering of the issue.
func (i Issue) String() string {
	if i.Message == "" {
		return string(i.Raw)
	}
	var parts []string
	if i.Row != "" {
		parts = append(parts, "row "+i.Row+":")
	}
	if i.ErrorType != "" {
		parts = append(parts, i.ErrorType+":")
	}
	parts = append(parts, i.Message)
	if i.Column != "" || i.Field != "" {
		name := i.Column
		if name == "" {
			name = i.Field
		}
		detail := name
		if i.Value != "" {
			detail += "=" + i.Value
		}
		parts = append(parts, "("+detail+")")
	}
	if i.Suggestion != "" {
		parts = append(parts, "-- "+i.Suggestion)
	}
	return strings.Join(parts, " ")
}

// RowNumber returns Row as an integer, when it is one.
func (i Issue) RowNumber() (int64, bool) {
	n, err := strconv.ParseInt(i.Row, 10, 64)
	return n, err == nil
}
