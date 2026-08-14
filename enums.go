package turbobulk

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Mode is the write behavior of a Load call.
type Mode string

const (
	// ModeInsert inserts every row, failing the job on a conflict. It is the
	// default when WithMode is not supplied.
	ModeInsert Mode = "insert"
	// ModeUpsert inserts rows and updates the ones that conflict. See
	// WithConflictFields and WithConflictConstraint for how a conflict is
	// detected.
	ModeUpsert Mode = "upsert"
)

// modes lists every Mode the server accepts. It drives validation and names the
// alternatives in the resulting error.
var modes = []Mode{ModeInsert, ModeUpsert}

// ValidationMode is how much server-side validation a Load call performs.
type ValidationMode string

const (
	// ValidationModeNone skips validation. Fastest, and appropriate only for
	// data already known to be valid.
	ValidationModeNone ValidationMode = "none"
	// ValidationModeAuto validates what the load requires. It is the default
	// when WithValidationMode is not supplied.
	ValidationModeAuto ValidationMode = "auto"
	// ValidationModeFull runs complete Django model validation.
	ValidationModeFull ValidationMode = "full"
)

// validationModes lists every ValidationMode the server accepts.
var validationModes = []ValidationMode{ValidationModeNone, ValidationModeAuto, ValidationModeFull}

// Format is the file format of an export.
type Format string

const (
	// FormatJSONL exports gzipped JSON Lines. It is the default when WithFormat
	// is not supplied.
	FormatJSONL Format = "jsonl"
	// FormatParquet exports Apache Parquet.
	FormatParquet Format = "parquet"
)

// formats lists every Format the server accepts.
var formats = []Format{FormatJSONL, FormatParquet}

// Status is the state of a bulk operation job.
//
// Unlike Mode, ValidationMode, and Format, a Status is received rather than
// sent, so the server is the authority on the set and this client does not
// reject values it does not recognize: a status introduced by a later server
// version decodes into a Status unchanged. Compare against the constants below,
// and use IsTerminal rather than enumerating them, so an unfamiliar value is
// treated as still running instead of silently matching a failure branch.
type Status string

const (
	// StatusPending means the job is queued and has not started.
	StatusPending Status = "pending"
	// StatusRunning means the job is executing.
	StatusRunning Status = "running"
	// StatusCompleted means the job finished successfully.
	StatusCompleted Status = "completed"
	// StatusErrored means the job finished unsuccessfully.
	StatusErrored Status = "errored"
	// StatusFailed is a second spelling of a job that finished
	// unsuccessfully. The API reference documents only StatusErrored, but the
	// server has reported both, so both are treated as failures.
	StatusFailed Status = "failed"
)

// IsFailure reports whether s is a terminal state in which the job did not
// succeed.
func (s Status) IsFailure() bool {
	return s == StatusErrored || s == StatusFailed
}

// IsTerminal reports whether s is a state the job will not leave, so polling
// can stop. An unrecognized status is not terminal, which is what keeps a
// status added by a later server version from ending a poll early.
func (s Status) IsTerminal() bool {
	return s == StatusCompleted || s.IsFailure()
}

// validateEnum returns an error unless v is one of allowed, naming the option
// that carried it and listing the legal values.
//
// It is written over a type parameter because Mode, ValidationMode, and Format
// need identical checking and share no method set — one implementation, several
// types, which is the case https://go.dev/blog/when-generics endorses. The
// ~string constraint is what lets it quote the underlying value.
func validateEnum[T ~string](option string, v T, allowed []T) error {
	if slices.Contains(allowed, v) {
		return nil
	}
	quoted := make([]string, len(allowed))
	for i, a := range allowed {
		quoted[i] = strconv.Quote(string(a))
	}
	return &ValidationError{Msg: fmt.Sprintf(
		"turbobulk: %s: unknown value %q, want one of %s",
		option, string(v), strings.Join(quoted, ", "),
	)}
}
