package turbobulk

import (
	"context"
	"encoding/json"
	"fmt"
)

// Load submits a bulk insert or upsert job for the data file at dataPath,
// which may be JSONL, gzipped JSONL, or Parquet — the server detects the
// format. By default it polls until the job completes; see WithNoWait.
func (c *Client) Load(ctx context.Context, model, dataPath string, opts ...LoadOption) (*JobResult, error) {
	r := newRequest()
	r.progress = c.progress
	r.mode = ModeInsert
	r.validationMode = ValidationModeAuto
	r.form.Set("model", model)
	r.form.Set("create_changelogs", "true")
	for _, o := range opts {
		o.applyLoad(r)
	}
	r.form.Set("mode", string(r.mode))
	r.form.Set("validation_mode", string(r.validationMode))
	if r.dryRun {
		r.form.Set("dry_run", "true")
	}

	verb := string(r.mode)
	if r.dryRun {
		verb = "dry-run " + verb
	}
	r.operationLabel = verb + " " + model

	return c.submitFileJob(ctx, c.apiPath("load"), dataPath, r)
}

// Validate checks a data file without committing changes. It is Load with
// dry-run forced on.
func (c *Client) Validate(ctx context.Context, model, dataPath string, opts ...LoadOption) (*JobResult, error) {
	return c.Load(ctx, model, dataPath, append(opts, WithDryRun())...)
}

// Delete submits a bulk delete job. The file at dataPath holds the keys
// identifying rows to remove, defaulting to primary keys; see WithKeyFields.
func (c *Client) Delete(ctx context.Context, model, dataPath string, opts ...DeleteOption) (*JobResult, error) {
	r := newRequest()
	r.progress = c.progress
	r.form.Set("model", model)
	r.form.Set("cascade_nullable_fks", "true")
	r.form.Set("create_changelogs", "true")
	for _, o := range opts {
		o.applyDelete(r)
	}

	if r.dryRun {
		r.form.Set("dry_run", "true")
	}

	verb := "delete"
	if r.dryRun {
		verb = "dry-run delete"
	}
	r.operationLabel = verb + " " + model

	return c.submitFileJob(ctx, c.apiPath("delete"), dataPath, r)
}

// submitFileJob uploads dataPath to endpoint and, unless WithNoWait was set,
// polls the resulting job to completion. It is the shared path for Load and
// Delete, so post_hooks encoding lives here once rather than in each public
// method. The missing-file check is one level further down, in postMultipart,
// which opens dataPath before building a request or starting a goroutine.
func (c *Client) submitFileJob(ctx context.Context, endpoint, dataPath string, r *request) (*JobResult, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	// Encoded here rather than in the option so Load and Delete share one path.
	if r.postHooks != nil {
		encoded, err := json.Marshal(r.postHooks)
		if err != nil {
			return nil, &ValidationError{Msg: "turbobulk: encoding post_hooks", Err: err}
		}
		r.form.Set("post_hooks", string(encoded))
	}

	// postMultipart opens dataPath before constructing any HTTP request, so a
	// missing file fails here with a clear *ValidationError and no request is
	// ever attempted.
	resp, err := c.postMultipart(ctx, endpoint, r.form, dataPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if err := c.checkResponse(resp); err != nil {
		return nil, err
	}

	var submitted JobResult
	if err := decodeJSON(resp, &submitted); err != nil {
		return nil, err
	}

	if !r.wait {
		return &submitted, nil
	}
	if submitted.JobID == "" {
		return nil, &ValidationError{Msg: fmt.Sprintf("turbobulk: no job_id in %s response", r.operationLabel)}
	}
	return c.waitForJob(ctx, submitted.JobID, r)
}
