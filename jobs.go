package turbobulk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Progress reports a job status change to a callback installed by
// WithProgress.
type Progress struct {
	// Operation is a human-readable label such as "insert dcim.site".
	Operation string
	// JobID is the identifier of the job this event reports on.
	JobID string
	// Status is the job's current status.
	Status Status
	// Elapsed is the time since polling for this job began.
	Elapsed time.Duration
	// Result is the full job result, set only on the terminal event: Status
	// completed, errored, or failed. It is nil on every earlier event, so a
	// non-nil Result means the job has finished. Check Status to tell
	// success from failure.
	Result *JobResult
}

// LogProgress returns a progress callback that writes human-readable lines to
// w, reproducing the output the Python client printed when verbose was set.
func LogProgress(w io.Writer) func(Progress) {
	return func(p Progress) {
		// Progress output is advisory: a caller whose writer is failing will
		// find out from whatever it does with that writer, and dropping the
		// callback's own work would be worse than a lost log line.
		_, _ = fmt.Fprintf(w, "[%.1fs] %s: %s\n", p.Elapsed.Seconds(), p.Operation, p.Status)
		if p.Result == nil || p.Status != StatusCompleted {
			return
		}
		rows := "N/A"
		if p.Result.Data != nil {
			rows = fmt.Sprintf("%d", p.Result.Data.RowsAffected)
		}
		duration := "N/A"
		if p.Result.DurationSeconds != nil {
			duration = trimFloat(*p.Result.DurationSeconds)
		}
		_, _ = fmt.Fprintf(w, "Completed: %s rows in %ss\n", rows, duration)
	}
}

// trimFloat formats a float without trailing zeros, so 14.5 prints as "14.5"
// and 3.0 prints as "3".
func trimFloat(f float64) string {
	return fmt.Sprintf("%g", f)
}

// JobStatus returns the current status of a bulk operation job.
func (c *Client) JobStatus(ctx context.Context, jobID string) (*JobResult, error) {
	var out JobResult
	if err := c.get(ctx, c.apiPath("jobs", jobID), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// WaitForJob polls a job until it reaches a terminal state. A job that ends in
// the errored or failed state returns *JobFailedError carrying the full result.
//
// Polling stops at the earlier of the poll timeout (one hour by default, see
// WithPollTimeout) and the context's deadline, even while a status read is
// still waiting on the server. A status read that fails transiently does not
// end the poll; see WithPollFailureGrace.
func (c *Client) WaitForJob(ctx context.Context, jobID string, opts ...WaitOption) (*JobResult, error) {
	r := newRequest()
	r.progress = c.progress
	for _, o := range opts {
		o.applyWait(r)
	}
	if err := r.validate(); err != nil {
		return nil, err
	}
	return c.waitForJob(ctx, jobID, r)
}

// waitForJob is the shared polling loop used by WaitForJob, Load, Delete, and
// Export. It takes an already-populated request so callers do not re-apply
// options.
func (c *Client) waitForJob(ctx context.Context, jobID string, r *request) (*JobResult, error) {
	operation := r.operationLabel
	if operation == "" {
		operation = "operation"
	}

	start := time.Now()

	// The poll timeout is a deadline on a derived context rather than an instant
	// compared at the top of each iteration. That is what makes it a cap.
	//
	// Comparing an instant only bounded the gaps between polls, so it had two
	// holes. A status request that never came back was never interrupted, and the
	// call blocked indefinitely however short the timeout — the deadline was only
	// consulted once the request returned. And because the check ran before the
	// next poll rather than when the deadline passed, expiry was noticed one full
	// poll interval late, after issuing a request the caller had no budget left
	// for. A context deadline closes both: it applies to each request and to the
	// wait between them, and fires the moment it expires.
	pollCtx, cancel := context.WithTimeout(ctx, r.pollTimeout)
	defer cancel()

	var lastStatus Status
	// firstFailure marks the start of the current run of failed status reads
	// and is zeroed by every successful one, so the grace window covers
	// consecutive failures rather than their lifetime total.
	var firstFailure time.Time

	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	for {
		result, err := c.JobStatus(pollCtx, jobID)
		if err != nil {
			// A cancelled pollCtx surfaces here as a transport error naming the
			// GET. Report why polling ended instead, which is what the caller
			// needs to see. Checked before the grace window, so a zero grace
			// still reports the timeout rather than an unreadable status.
			if ended := pollEnded(ctx, pollCtx, jobID, r.pollTimeout); ended != nil {
				return nil, ended
			}
			if !retryableStatusErr(ctx, err) {
				return nil, err
			}
			if firstFailure.IsZero() {
				firstFailure = time.Now()
			}
			// A non-positive grace is checked separately so the first
			// failure is fatal, rather than relying on a comparison
			// against an elapsed time that has only just started.
			if r.pollFailureGrace <= 0 || time.Since(firstFailure) > r.pollFailureGrace {
				return nil, &ConnectionError{
					Op:  fmt.Sprintf("job %s status unreadable for %s", jobID, r.pollFailureGrace),
					Err: err,
				}
			}
			// No extra backoff: the ticker already spaces attempts by the
			// poll interval, and the poll timeout still bounds the whole
			// wait.
			if err := awaitTick(ctx, pollCtx, jobID, r.pollTimeout, ticker); err != nil {
				return nil, err
			}
			continue
		}
		firstFailure = time.Time{}

		elapsed := time.Since(start)
		if r.progress != nil && result.Status != lastStatus {
			ev := Progress{
				Operation: operation,
				JobID:     jobID,
				Status:    result.Status,
				Elapsed:   elapsed,
			}
			if result.Status.IsTerminal() {
				ev.Result = result
			}
			r.progress(ev)
			lastStatus = result.Status
		}

		// Tested with the predicates rather than by enumerating statuses, so a
		// status a later server version introduces is treated as still running
		// instead of falling through to a failure branch.
		switch {
		case result.Status == StatusCompleted:
			return result, nil
		case result.Status.IsFailure():
			msg := "unknown error"
			if result.Data != nil && result.Data.Error != nil && result.Data.Error.Message != "" {
				msg = result.Data.Error.Message
			} else if result.Error != "" {
				msg = result.Error
			}
			// The server's text goes through collapseSpace: a traceback or a
			// multi-line constraint violation would otherwise put newlines in
			// the error string.
			return nil, &JobFailedError{Msg: "turbobulk: job failed: " + collapseSpace(msg), Result: result}
		}

		if err := awaitTick(ctx, pollCtx, jobID, r.pollTimeout, ticker); err != nil {
			return nil, err
		}
	}
}

// awaitTick blocks until the next poll tick. It returns the error from
// pollEnded if pollCtx is done first, whether the caller canceled ctx or the
// poll timeout expired.
func awaitTick(ctx, pollCtx context.Context, jobID string, pollTimeout time.Duration, ticker *time.Ticker) error {
	select {
	case <-pollCtx.Done():
		// pollCtx being done means one of pollEnded's two causes applies, so
		// it cannot return nil here.
		return pollEnded(ctx, pollCtx, jobID, pollTimeout)
	case <-ticker.C:
		return nil
	}
}

// retryableStatusErr reports whether a failed job status read is transient
// enough to be worth polling through. Transport failures, rate limiting and
// server-side errors are transient, as is the 404 a job can return in the
// window between submission and becoming readable. An authentication failure,
// a response the client cannot parse, and a canceled context will not resolve
// on a retry, so they end the poll immediately.
func retryableStatusErr(ctx context.Context, err error) bool {
	// Checked first because c.do wraps a canceled context into a
	// *ConnectionError, which would otherwise read as retryable. The poll
	// loop would still stop at its next tick, but a classifier that calls
	// cancellation transient is a trap for any later caller.
	if ctx.Err() != nil {
		return false
	}

	var authErr *AuthError
	if errors.As(err, &authErr) {
		return false
	}

	// A ValidationError here means the server answered 2xx with a body that
	// is not the JobResult shape — a contract problem, not a blip.
	var valErr *ValidationError
	if errors.As(err, &valErr) {
		return false
	}

	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == http.StatusNotFound ||
			httpErr.StatusCode == http.StatusTooManyRequests ||
			httpErr.StatusCode >= 500
	}

	var connErr *ConnectionError
	return errors.As(err, &connErr)
}

// pollEnded reports why polling stopped, or nil if it has not stopped.
//
// pollCtx is the caller's ctx plus the poll timeout, so the two are told apart by
// which one is done: a finished pollCtx under a still-live ctx means this
// package's own deadline expired rather than the caller giving up.
func pollEnded(ctx, pollCtx context.Context, jobID string, pollTimeout time.Duration) error {
	if ctx.Err() != nil {
		return &ConnectionError{Op: "polling job " + jobID, Err: ctx.Err()}
	}
	if pollCtx.Err() != nil {
		return &ConnectionError{
			Op:  fmt.Sprintf("job %s timed out after %s", jobID, pollTimeout),
			Err: context.DeadlineExceeded,
		}
	}
	return nil
}
