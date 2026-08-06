package turbobulk

import (
	"context"
	"fmt"
	"io"
	"time"
)

// Progress reports a job status change to a callback installed by
// WithProgress.
type Progress struct {
	// Operation is a human-readable label such as "insert dcim.site".
	Operation string
	// JobID is the identifier of the job this event reports on.
	JobID string
	// Status is the job's current status, e.g. "pending", "running", "done".
	Status string
	// Elapsed is the time since polling for this job began.
	Elapsed time.Duration
	// Result is set only on the terminal event.
	Result *JobResult
}

// LogProgress returns a progress callback that writes human-readable lines to
// w, reproducing the output the Python client printed when verbose was set.
func LogProgress(w io.Writer) func(Progress) {
	return func(p Progress) {
		fmt.Fprintf(w, "[%.1fs] %s: %s\n", p.Elapsed.Seconds(), p.Operation, p.Status)
		if p.Result == nil || p.Status != "completed" {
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
		fmt.Fprintf(w, "Completed: %s rows in %ss\n", rows, duration)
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
	if err := c.get(ctx, c.apiBase()+"/jobs/"+jobID+"/", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// WaitForJob polls a job until it reaches a terminal state. A job that ends in
// the errored or failed state returns *JobFailedError carrying the full result.
//
// Polling stops at the earlier of the poll timeout (one hour by default, see
// WithPollTimeout) and the context's deadline.
func (c *Client) WaitForJob(ctx context.Context, jobID string, opts ...WaitOption) (*JobResult, error) {
	r := newRequest()
	r.progress = c.progress
	for _, o := range opts {
		o.applyWait(r)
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
	deadline := start.Add(r.pollTimeout)
	lastStatus := ""

	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	for {
		if time.Now().After(deadline) {
			return nil, &ConnectionError{
				Op:  fmt.Sprintf("job %s timed out after %s", jobID, r.pollTimeout),
				Err: context.DeadlineExceeded,
			}
		}

		result, err := c.JobStatus(ctx, jobID)
		if err != nil {
			return nil, err
		}

		elapsed := time.Since(start)
		if r.progress != nil && result.Status != lastStatus {
			r.progress(Progress{
				Operation: operation,
				JobID:     jobID,
				Status:    result.Status,
				Elapsed:   elapsed,
				Result:    result,
			})
			lastStatus = result.Status
		}

		switch result.Status {
		case "completed":
			return result, nil
		case "errored", "failed":
			msg := "Unknown error"
			if result.Data != nil && result.Data.Error != nil && result.Data.Error.Message != "" {
				msg = result.Data.Error.Message
			} else if result.Error != "" {
				msg = result.Error
			}
			return nil, &JobFailedError{Msg: "turbobulk: job failed: " + msg, Result: result}
		}

		select {
		case <-ctx.Done():
			return nil, &ConnectionError{Op: "polling job " + jobID, Err: ctx.Err()}
		case <-ticker.C:
		}
	}
}
