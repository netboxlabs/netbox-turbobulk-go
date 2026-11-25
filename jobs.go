package turbobulk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// JobStatus is the lifecycle state of a bulk operation job, as NetBox's job
// framework reports it.
type JobStatus string

// Job statuses as reported by NetBox's job framework.
const (
	JobPending   JobStatus = "pending"
	JobScheduled JobStatus = "scheduled"
	JobRunning   JobStatus = "running"
	JobCompleted JobStatus = "completed"
	JobErrored   JobStatus = "errored"
	JobFailed    JobStatus = "failed"
)

// IsTerminal reports whether the job has finished, successfully or not.
func (s JobStatus) IsTerminal() bool { return s == JobCompleted || s.IsFailure() }

// IsFailure reports whether the job finished in a failure state.
func (s JobStatus) IsFailure() bool { return s == JobErrored || s == JobFailed }

// Job is a bulk operation job. It covers both the submission response (job_id,
// status, status_url, message) and the full status document returned by
// [Client.GetJob].
type Job struct {
	JobID     string     `json:"job_id"`
	Name      string     `json:"name"`
	Status    JobStatus  `json:"status"`
	Created   *time.Time `json:"created"`
	Started   *time.Time `json:"started"`
	Completed *time.Time `json:"completed"`
	User      string     `json:"user"`
	// Data holds the operation-specific result payload. It is nil until the
	// server populates it.
	Data *JobData `json:"data"`
	// Error is NetBox's top-level failure summary, "" on success. The
	// structured detail is in Data.Error.
	Error           string   `json:"error"`
	DurationSeconds *float64 `json:"duration_seconds"`
	StatusURL       string   `json:"status_url"`
	// DownloadURL is set on completed export jobs.
	DownloadURL string `json:"download_url"`
	Message     string `json:"message"`
	// DryRun is set on load/delete submission responses.
	DryRun bool `json:"dry_run"`

	// Raw is the undecoded job document.
	Raw json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a job and retains the raw document.
func (j *Job) UnmarshalJSON(data []byte) error {
	type alias Job
	var decoded alias
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*j = Job(decoded)
	j.Raw = append(j.Raw[:0], data...)
	return nil
}

// Duration returns the server-reported job duration (started to completed),
// or zero when the job has not completed.
func (j *Job) Duration() time.Duration {
	if j == nil || j.DurationSeconds == nil {
		return 0
	}
	return time.Duration(*j.DurationSeconds * float64(time.Second))
}

// DryRunResult returns the validation outcome of a dry-run job. The boolean is
// false when the job was not a dry run or has not reported a result yet.
func (j *Job) DryRunResult() (*DryRunResult, bool) {
	if j == nil || j.Data == nil || j.Data.Valid == nil {
		return nil, false
	}
	errs, warns := flattenIssues(j.Data.Errors, "error")
	moreWarns, _ := flattenIssues(j.Data.Warnings, "warning")
	return &DryRunResult{
		Model:           j.Data.Model,
		Valid:           *j.Data.Valid,
		Rows:            j.Data.Rows,
		Errors:          errs,
		Warnings:        append(warns, moreWarns...),
		FKsWouldNullify: j.Data.FKsWouldNullify,
		Job:             j,
	}, true
}

// flattenIssues expands pre-validation summary issues into their per-row
// violations. Violations whose severity is "warning" are returned separately
// so a summary listed under errors can still contribute warnings; issues
// without violations are passed through unchanged with the given default
// severity.
func flattenIssues(issues []Issue, defaultSeverity string) (primary, warnings []Issue) {
	for _, issue := range issues {
		if len(issue.Violations) == 0 {
			primary = append(primary, issue)
			continue
		}
		for _, v := range issue.Violations {
			switch {
			case v.Severity == "warning" && defaultSeverity != "warning":
				warnings = append(warnings, v)
			default:
				primary = append(primary, v)
			}
		}
	}
	return primary, warnings
}

// ValidationError returns a [ValidationError] describing a dry run that
// reported invalid data, or nil when the data was valid or the job was not a
// dry run.
func (j *Job) ValidationError() error {
	result, ok := j.DryRunResult()
	if !ok {
		return nil
	}
	return result.Err()
}

// DryRunResult is the outcome of a dry-run load or delete: what would have
// happened, without anything having been committed.
type DryRunResult struct {
	Model string
	// Valid is true when every row passed validation.
	Valid bool
	// Rows is how many rows would have been written or deleted.
	Rows int64
	// Errors lists the problems found. Empty when Valid.
	Errors []Issue
	// Warnings lists non-fatal findings.
	Warnings []Issue
	// FKsWouldNullify is how many nullable foreign keys a delete would clear.
	FKsWouldNullify int64
	// Job is the completed dry-run job.
	Job *Job
}

// Err returns a [ValidationError] when the data was invalid, else nil.
func (r *DryRunResult) Err() error {
	if r == nil || r.Valid {
		return nil
	}
	return &ValidationError{Model: r.Model, Errors: r.Errors, Warnings: r.Warnings}
}

// JobData is the result payload of a job. Which fields are populated depends
// on the operation: loads report rows_inserted/rows_updated, deletes
// rows_deleted/fks_nullified, exports rows_exported/file_path, and dry runs
// valid/rows/errors.
//
// Decoding is tolerant: fields this struct does not model stay reachable
// through Raw, [JobData.Get], [JobData.Int] and [JobData.String].
type JobData struct {
	Model  string `json:"model"`
	Mode   string `json:"mode"`
	Branch string `json:"branch"`
	DryRun bool   `json:"dry_run"`

	RowsProcessed     int64 `json:"rows_processed"`
	RowsInserted      int64 `json:"rows_inserted"`
	RowsUpdated       int64 `json:"rows_updated"`
	RowsDeleted       int64 `json:"rows_deleted"`
	RowsAffected      int64 `json:"rows_affected"`
	RowsExported      int64 `json:"rows_exported"`
	FKsNullified      int64 `json:"fks_nullified"`
	TagsProcessed     int64 `json:"tags_processed"`
	ChangelogsCreated int64 `json:"changelogs_created"`
	SaveHooksApplied  int64 `json:"save_hooks_applied"`
	// DurationSeconds is the operation's own timing, as distinct from the job
	// framework's started-to-completed duration on [Job].
	DurationSeconds *float64 `json:"duration_seconds"`

	// Dry-run fields.
	Valid           *bool   `json:"valid"`
	Rows            int64   `json:"rows"`
	FKsWouldNullify int64   `json:"fks_would_nullify"`
	Errors          []Issue `json:"errors"`
	Warnings        []Issue `json:"warnings"`

	// Failure fields.
	Success *bool  `json:"success"`
	Error   *Issue `json:"error"`

	PostHooks          map[string]PostHookResult `json:"post_hooks"`
	PreValidation      json.RawMessage           `json:"pre_validation"`
	FullValidation     json.RawMessage           `json:"full_validation"`
	EventDispatchJobID string                    `json:"event_dispatch_job_id"`
	EventDispatchNote  json.RawMessage           `json:"event_dispatch_skipped"`

	// Export fields.
	FilePath      string `json:"file_path"`
	FileURL       string `json:"file_url"`
	FileSizeBytes int64  `json:"file_size_bytes"`
	// CacheStored reports whether the export was stored in the server cache;
	// when true CacheKey and CacheVersion identify the build.
	CacheStored  *bool  `json:"cache_stored"`
	CacheKey     string `json:"cache_key"`
	CacheVersion string `json:"cache_version"`

	// Raw is the undecoded payload.
	Raw json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes the payload tolerantly, always retaining Raw.
func (d *JobData) UnmarshalJSON(data []byte) error {
	d.Raw = append(d.Raw[:0], data...)
	type alias JobData
	var decoded alias
	if err := json.Unmarshal(data, &decoded); err != nil && !partialDecode(data, err) {
		// Not an object at all: keep the raw payload rather than failing the job.
		return nil //nolint:nilerr // tolerant by design; Raw preserves the payload
	}
	// On a type mismatch encoding/json has still filled every other field, so
	// one drifted key never erases the counters next to it.
	raw := d.Raw
	*d = JobData(decoded)
	d.Raw = raw
	return nil
}

// Get looks up a top-level key in the raw payload, for operation-specific
// fields this struct does not model.
func (d *JobData) Get(name string) (json.RawMessage, bool) {
	if d == nil || len(d.Raw) == 0 {
		return nil, false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(d.Raw, &fields); err != nil {
		return nil, false
	}
	value, ok := fields[name]
	return value, ok
}

// Int looks up a numeric key in the raw payload. The boolean reports whether
// the key was present and numeric.
func (d *JobData) Int(name string) (int64, bool) {
	value, ok := d.Get(name)
	if !ok {
		return 0, false
	}
	var num json.Number
	if err := json.Unmarshal(value, &num); err == nil {
		if n, err := num.Int64(); err == nil {
			return n, true
		}
		if f, err := num.Float64(); err == nil {
			return int64(f), true
		}
		return 0, false
	}
	var s string
	if err := json.Unmarshal(value, &s); err == nil {
		n, err := strconv.ParseInt(s, 10, 64)
		return n, err == nil
	}
	return 0, false
}

// String looks up a string key in the raw payload.
func (d *JobData) String(name string) (string, bool) {
	value, ok := d.Get(name)
	if !ok {
		return "", false
	}
	var s string
	if err := json.Unmarshal(value, &s); err != nil {
		return "", false
	}
	return s, true
}

// PostHookResult is the outcome of a single post-operation hook.
type PostHookResult struct {
	Success bool `json:"success"`
	// Skipped is true when the hook was disabled or did not apply to the
	// model; Reason says why when the server gave one.
	Skipped bool   `json:"skipped"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
	Error   string `json:"error"`

	// Raw is the undecoded hook result, with every hook-specific count.
	Raw json.RawMessage `json:"-"`
}

// UnmarshalJSON tolerates non-object hook results, keeping them in Raw, and
// the two meanings the server gives "skipped": a boolean flag ("this hook did
// not run") or a count of rows a hook chose not to touch (fix_denormalized
// reports {"success": true, "skipped": 0, ...}). Only the flag sets Skipped;
// a count stays reachable through Int("skipped").
func (r *PostHookResult) UnmarshalJSON(data []byte) error {
	r.Raw = append(r.Raw[:0], data...)
	var decoded struct {
		Success bool            `json:"success"`
		Skipped json.RawMessage `json:"skipped"`
		Reason  string          `json:"reason"`
		Message string          `json:"message"`
		Error   string          `json:"error"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil && !partialDecode(data, err) {
		return nil //nolint:nilerr // tolerant by design; Raw preserves the payload
	}
	raw := r.Raw
	*r = PostHookResult{Success: decoded.Success, Reason: decoded.Reason, Message: decoded.Message, Error: decoded.Error, Raw: raw}
	var flag bool
	if err := json.Unmarshal(decoded.Skipped, &flag); err == nil {
		r.Skipped = flag
	}
	return nil
}

// Int looks up a numeric key in the hook result, e.g. "reindexed".
func (r *PostHookResult) Int(name string) (int64, bool) {
	if r == nil || len(r.Raw) == 0 {
		return 0, false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(r.Raw, &fields); err != nil {
		return 0, false
	}
	var num json.Number
	if err := json.Unmarshal(fields[name], &num); err != nil {
		return 0, false
	}
	if n, err := num.Int64(); err == nil {
		return n, true
	}
	f, err := num.Float64()
	return int64(f), err == nil
}

// PollBackoff shapes the delay between job status polls.
//
// A flat interval fits a job of unknown duration badly: too short wastes
// requests on a ten-minute export, too long adds latency to a job that finishes
// at once. The default starts below the nominal interval and grows past it.
//
// The zero value means "use the defaults", derived from the request's
// PollInterval. Set Factor to 1 for a flat interval.
type PollBackoff struct {
	// Initial is the first delay. Zero means a quarter of PollInterval, floored
	// at 250ms but never longer than PollInterval itself.
	Initial time.Duration
	// Max caps the delay. Zero means four times PollInterval.
	Max time.Duration
	// Factor multiplies the delay after each poll. Zero means 1.5; values below
	// 1 are treated as 1 (a flat interval).
	Factor float64
}

// resolve fills the zero fields from a nominal poll interval.
func (b PollBackoff) resolve(interval time.Duration) PollBackoff {
	if interval <= 0 {
		interval = DefaultPollInterval
	}
	resolved := b
	if resolved.Initial <= 0 {
		resolved.Initial = interval / 4
		if floor := min(250*time.Millisecond, interval); resolved.Initial < floor {
			resolved.Initial = floor
		}
	}
	if resolved.Max <= 0 {
		resolved.Max = interval * 4
	}
	if resolved.Max < resolved.Initial {
		resolved.Max = resolved.Initial
	}
	if resolved.Factor < 1 {
		if resolved.Factor == 0 {
			resolved.Factor = 1.5
		} else {
			resolved.Factor = 1
		}
	}
	return resolved
}

// next grows a delay, capped at Max.
func (b PollBackoff) next(delay time.Duration) time.Duration {
	grown := time.Duration(float64(delay) * b.Factor)
	if grown > b.Max {
		return b.Max
	}
	if grown < delay {
		return delay
	}
	return grown
}

// WaitOptions controls job status polling.
type WaitOptions struct {
	// PollInterval is the nominal delay between status requests. Defaults to
	// [DefaultPollInterval].
	PollInterval time.Duration
	// Timeout bounds the total wait. Zero uses [DefaultJobTimeout]; a negative
	// value waits indefinitely, subject to the context.
	Timeout time.Duration
	// Progress receives status updates.
	Progress ProgressFunc
	// Operation labels the job in progress messages, e.g. "insert dcim.site".
	Operation string
	// Backoff overrides the client's polling backoff for this wait.
	Backoff *PollBackoff
}

// GetJob returns the current status of a bulk operation job.
func (c *Client) GetJob(ctx context.Context, jobID string) (*Job, error) {
	if jobID == "" {
		return nil, errorf("job ID is required")
	}
	var job Job
	if err := c.getJSON(ctx, c.apiBase+"/jobs/"+url.PathEscape(jobID)+"/", &job); err != nil {
		return nil, err
	}
	return &job, nil
}

// WaitForJob polls until the job reaches a terminal state. A completed job is
// returned; a failed one yields a [JobFailedError] carrying the final document;
// exceeding Timeout yields an error matching [ErrTimeout].
//
// Transient failures to read the status (transport errors, 429, 5xx) are
// tolerated for the client's poll failure grace period on top of the per-request
// retry policy, so a brief outage mid-job does not abandon it.
func (c *Client) WaitForJob(ctx context.Context, jobID string, opts WaitOptions) (*Job, error) {
	if jobID == "" {
		return nil, errorf("job ID is required")
	}

	interval := opts.PollInterval
	if interval <= 0 {
		interval = DefaultPollInterval
	}
	backoff := c.pollBackoff
	if opts.Backoff != nil {
		backoff = *opts.Backoff
	}
	backoff = backoff.resolve(interval)
	delay := backoff.Initial
	timeout := opts.Timeout
	if timeout == 0 {
		timeout = DefaultJobTimeout
	}
	operation := opts.Operation
	if operation == "" {
		operation = "job"
	}
	progress := c.progressFor(opts.Progress)

	start := time.Now()
	waitCtx := ctx
	if timeout > 0 {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	var (
		lastStatus   JobStatus
		firstPoll    = true
		firstFailure time.Time
	)

	for {
		job, err := c.GetJob(waitCtx, jobID)
		if err != nil {
			if waitErr := c.waitContextError(ctx, waitCtx, jobID, timeout, time.Since(start)); waitErr != nil {
				return nil, waitErr
			}
			if !transientPollError(err) {
				return nil, err
			}
			if firstFailure.IsZero() {
				firstFailure = time.Now()
			}
			if c.pollFailureGrace <= 0 || time.Since(firstFailure) > c.pollFailureGrace {
				return nil, wrapErrorf(err, "job %s: status unreadable for %s", jobID, c.pollFailureGrace.Round(time.Second))
			}
			c.logger.Debug("turbobulk job status unreadable, retrying", "job", jobID, "cause", err)
		} else {
			firstFailure = time.Time{}
			elapsed := time.Since(start)
			if firstPoll || job.Status != lastStatus {
				progress.emit(Progress{
					Event:     EventStatusChange,
					Message:   fmt.Sprintf("[%.1fs] %s: %s", elapsed.Seconds(), operation, job.Status),
					Operation: operation,
					Model:     job.model(),
					JobID:     jobID,
					Status:    job.Status,
					Elapsed:   elapsed,
					Job:       job,
				})
				lastStatus = job.Status
				firstPoll = false
			}

			switch {
			case job.Status == JobCompleted:
				progress.emit(Progress{
					Event:     EventCompleted,
					Message:   fmt.Sprintf("Completed: %s in %ss", formatRows(job), formatDuration(job)),
					Operation: operation,
					Model:     job.model(),
					JobID:     jobID,
					Status:    job.Status,
					Elapsed:   elapsed,
					Job:       job,
					RowCount:  rowCount(job),
				})
				return job, nil
			case job.Status.IsFailure():
				return nil, &JobFailedError{Job: job}
			}
			c.logger.Debug("polling turbobulk job", "job", jobID, "status", job.Status, "next_poll_in", delay)
		}

		if err := sleepContext(waitCtx, delay); err != nil {
			if waitErr := c.waitContextError(ctx, waitCtx, jobID, timeout, time.Since(start)); waitErr != nil {
				return nil, waitErr
			}
			return nil, wrapErrorf(err, "waiting for job %s", jobID)
		}
		delay = backoff.next(delay)
	}
}

// waitContextError translates a canceled caller context or an expired wait
// timeout into a client error naming the job, or nil if neither applies.
func (c *Client) waitContextError(ctx, waitCtx context.Context, jobID string, timeout, elapsed time.Duration) error {
	if err := ctx.Err(); err != nil {
		return wrapErrorf(err, "waiting for job %s canceled after %s", jobID, elapsed.Round(time.Millisecond))
	}
	if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
		return &Error{
			Msg: fmt.Sprintf("job %s did not finish within %s; it is still running on the server and can be polled with WaitForJob", jobID, timeout),
			Err: fmt.Errorf("%w: %w", ErrTimeout, context.DeadlineExceeded),
		}
	}
	return nil
}

// transientPollError reports whether a failed status read is worth polling
// through. Authentication and permission failures, a 400/404 the server will
// keep returning, and a canceled context end the wait immediately.
func transientPollError(err error) bool {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.StatusCode == http.StatusTooManyRequests || apiErr.StatusCode >= 500
	}
	var connErr *ConnectionError
	if errors.As(err, &connErr) {
		return connErr.Err == nil || (!errors.Is(connErr.Err, context.Canceled) && !errors.Is(connErr.Err, context.DeadlineExceeded))
	}
	return false
}

// jobErrorMessage extracts the failure detail, preferring the structured error
// in the data payload, then NetBox's top-level error string.
func jobErrorMessage(job *Job) string {
	if job == nil {
		return "unknown error"
	}
	if job.Data != nil && job.Data.Error != nil {
		if msg := job.Data.Error.String(); msg != "" {
			return msg
		}
	}
	if job.Error != "" {
		return job.Error
	}
	return "unknown error"
}

func (j *Job) model() string {
	if j == nil || j.Data == nil {
		return ""
	}
	return j.Data.Model
}

// formatRows summarizes what a finished job did, using whichever counters the
// operation reports: loads report inserted/updated, deletes deleted, exports
// exported, dry runs the rows validated.
func formatRows(job *Job) string {
	d := job.Data
	if d == nil {
		return "N/A"
	}
	switch job.kind() {
	case kindExport:
		return fmt.Sprintf("%d rows exported", d.RowsExported)
	case kindDryRun:
		return fmt.Sprintf("%d rows validated", d.Rows)
	case kindDelete:
		if d.FKsNullified > 0 {
			return fmt.Sprintf("%d rows deleted, %d references cleared", d.RowsDeleted, d.FKsNullified)
		}
		return fmt.Sprintf("%d rows deleted", d.RowsDeleted)
	case kindLoad:
		if d.Mode == string(ModeUpsert) {
			return fmt.Sprintf("%d rows inserted, %d updated", d.RowsInserted, d.RowsUpdated)
		}
		return fmt.Sprintf("%d rows inserted", d.RowsInserted)
	}
	if d.RowsAffected > 0 {
		return fmt.Sprintf("%d rows affected", d.RowsAffected)
	}
	return "N/A rows"
}

// jobKind classifies a finished job from its data (and, failing that, the job
// name the server assigns).
type jobKind int

const (
	kindUnknown jobKind = iota
	kindExport
	kindDryRun
	kindDelete
	kindLoad
)

func (j *Job) kind() jobKind {
	d := j.Data
	switch {
	case d == nil:
		return kindUnknown
	case d.Valid != nil:
		return kindDryRun
	case d.RowsExported > 0, j.Name == "Bulk Export":
		return kindExport
	case d.RowsDeleted > 0, j.Name == "Bulk Delete":
		return kindDelete
	case d.RowsInserted > 0, d.RowsUpdated > 0, d.Mode != "":
		return kindLoad
	}
	return kindUnknown
}

// rowCount is the headline count for a finished job, by kind.
func rowCount(job *Job) int64 {
	d := job.Data
	if d == nil {
		return 0
	}
	switch job.kind() {
	case kindExport:
		return d.RowsExported
	case kindDryRun:
		return d.Rows
	case kindDelete:
		return d.RowsDeleted
	case kindLoad:
		return d.RowsInserted + d.RowsUpdated
	}
	return d.RowsAffected
}

func formatDuration(job *Job) string {
	if job.DurationSeconds == nil {
		return "N/A"
	}
	return strconv.FormatFloat(*job.DurationSeconds, 'g', -1, 64)
}
