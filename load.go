package turbobulk

import (
	"context"
	"encoding/json"
	"io"
	"strconv"
	"time"
)

// Mode selects the write behavior of a bulk load.
type Mode string

const (
	// ModeInsert inserts new rows and is the default.
	ModeInsert Mode = "insert"
	// ModeUpsert inserts or updates rows based on the conflict target.
	ModeUpsert Mode = "upsert"
)

// ValidationMode trades validation thoroughness against throughput.
type ValidationMode string

const (
	// ValidationNone checks database constraints only. Fastest.
	ValidationNone ValidationMode = "none"
	// ValidationAuto adds SQL pre-validation for IP addresses and prefixes.
	// The default.
	ValidationAuto ValidationMode = "auto"
	// ValidationFull runs Django full_clean() on every row. Slowest.
	ValidationFull ValidationMode = "full"
)

// Format is a data file format. For loads the server detects it from the file
// name and contents when unset; for exports it selects the output.
type Format string

const (
	// FormatJSONL is JSON Lines, optionally gzipped. The default export format.
	FormatJSONL Format = "jsonl"
	// FormatParquet is Apache Parquet, fastest for large datasets.
	FormatParquet Format = "parquet"
)

// PostHooks names the post-operation hooks a load or delete may enable or
// disable. All are enabled server-side by default.
const (
	HookFixDenormalized    = "fix_denormalized"
	HookRebuildSearchIndex = "rebuild_search_index"
	HookFixCounters        = "fix_counters"
	HookFixCableLinks      = "fix_cable_links"
	HookRebuildCablePaths  = "rebuild_cable_paths"
)

// LoadRequest describes a bulk insert or upsert.
//
// Exactly one of DataPath or Data identifies the payload. The file format
// (JSONL, gzipped JSONL, or Parquet) is detected server-side from the filename
// and contents, so a Data reader must be accompanied by Filename.
//
// Tri-state *bool fields distinguish "not specified" (nil, server default) from
// an explicit true or false; use [Bool] to set them.
type LoadRequest struct {
	// Model is the model identifier, e.g. "dcim.device". Required.
	Model string

	// DataPath is the path to the data file.
	DataPath string
	// Data streams the payload instead of reading from disk. Requires Filename.
	// The reader is consumed but never closed; the caller owns it.
	Data io.Reader
	// Filename names the upload. Defaults to the base name of DataPath.
	Filename string
	// DataSize is the length of Data when known. Readers of unknown length are
	// sent with chunked transfer encoding.
	DataSize int64
	// Format overrides server-side format detection. Leave empty for auto.
	Format Format

	// Mode selects insert (default) or upsert.
	Mode Mode
	// ConflictFields are the columns used to detect conflicts for upserts.
	// Defaults server-side to the primary key.
	ConflictFields []string
	// ConflictConstraint names a unique constraint for expression-based
	// conflicts. Overrides ConflictFields.
	ConflictConstraint string
	// ValidationMode defaults to [ValidationAuto].
	ValidationMode ValidationMode
	// PostHooks enables or disables individual post-operation hooks by name
	// (see the Hook* constants). Hooks not named keep their server default.
	PostHooks map[string]bool
	// CreateChangelogs generates ObjectChange records. Server default: true.
	CreateChangelogs *bool
	// DispatchEvents overrides the server's global event dispatch setting. nil
	// uses the global config.
	DispatchEvents *bool
	// ApplySaveHooks applies post-merge SQL fixups for computed fields (Device
	// location from Rack, custom field defaults, unit normalizations, scope
	// caches). Server default: false.
	ApplySaveHooks *bool
	// Branch targets a NetBox Branching branch by name.
	Branch string
	// DryRun validates the data without committing changes. The result is in
	// the returned job's [Job.DryRunResult].
	DryRun bool

	// NoWait returns as soon as the job is submitted, without polling.
	NoWait bool
	// PollInterval is the nominal delay between status polls. Defaults to
	// [DefaultPollInterval].
	PollInterval time.Duration
	// Timeout bounds the wait for completion. Zero uses [DefaultJobTimeout];
	// negative waits indefinitely, bounded only by the context.
	Timeout time.Duration
	// Progress receives status updates. nil falls back to the client default.
	Progress ProgressFunc
}

// DeleteRequest describes a bulk delete. The data file holds the key values of
// the rows to remove: one column per key field, the primary key by default.
type DeleteRequest struct {
	// Model is the model identifier, e.g. "dcim.device". Required.
	Model string

	// DataPath is the path to a file holding the keys to delete.
	DataPath string
	// Data streams the keys instead of reading from disk. Requires Filename.
	// The reader is consumed but never closed; the caller owns it.
	Data io.Reader
	// Filename names the upload. Defaults to the base name of DataPath.
	Filename string
	// DataSize is the length of Data when known.
	DataSize int64
	// Format overrides server-side format detection. Leave empty for auto.
	Format Format

	// KeyFields names the key columns. Defaults server-side to the primary key.
	KeyFields []string
	// CascadeNullableFKs clears nullable FK references before deleting. Server
	// default: true.
	CascadeNullableFKs *bool
	// PostHooks enables or disables individual post-operation hooks.
	PostHooks map[string]bool
	// CreateChangelogs generates ObjectChange records. Server default: true.
	CreateChangelogs *bool
	// DispatchEvents overrides the server's global event dispatch setting.
	DispatchEvents *bool
	// Branch targets a NetBox Branching branch by name.
	Branch string
	// DryRun counts the affected rows without deleting them.
	DryRun bool

	// NoWait returns as soon as the job is submitted, without polling.
	NoWait bool
	// PollInterval is the nominal delay between status polls.
	PollInterval time.Duration
	// Timeout bounds the wait for completion.
	Timeout time.Duration
	// Progress receives status updates.
	Progress ProgressFunc
}

// Load submits a bulk insert or upsert job.
//
// By default it polls until the job finishes and returns the completed job; set
// NoWait to return the submission response instead (poll it later with
// [Client.WaitForJob]). A job that fails yields a [JobFailedError] carrying the
// final job document. A dry run that finds invalid data is a successful job;
// inspect [Job.DryRunResult].
func (c *Client) Load(ctx context.Context, req LoadRequest) (*Job, error) {
	if req.Model == "" {
		return nil, errorf("model is required")
	}
	if req.Mode != "" && req.Mode != ModeInsert && req.Mode != ModeUpsert {
		return nil, errorf("invalid mode %q: use ModeInsert or ModeUpsert", req.Mode)
	}
	if req.ValidationMode != "" && req.ValidationMode != ValidationNone && req.ValidationMode != ValidationAuto && req.ValidationMode != ValidationFull {
		return nil, errorf("invalid validation mode %q: use ValidationNone, ValidationAuto or ValidationFull", req.ValidationMode)
	}
	if err := validateWait(req.NoWait, req.PollInterval); err != nil {
		return nil, err
	}

	src, err := openUpload(req.DataPath, req.Data, req.Filename, req.DataSize)
	if err != nil {
		return nil, err
	}
	defer func() { _ = src.Close() }()

	mode := req.Mode
	if mode == "" {
		mode = ModeInsert
	}
	validation := req.ValidationMode
	if validation == "" {
		validation = ValidationAuto
	}

	fields := []formField{
		{"model", req.Model},
		{"mode", string(mode)},
		{"validation_mode", string(validation)},
	}
	if req.Format != "" {
		fields = append(fields, formField{"format", string(req.Format)})
	}
	if req.CreateChangelogs != nil {
		fields = append(fields, formField{"create_changelogs", strconv.FormatBool(*req.CreateChangelogs)})
	}
	for _, field := range req.ConflictFields {
		fields = append(fields, formField{"conflict_fields", field})
	}
	if req.ConflictConstraint != "" {
		fields = append(fields, formField{"conflict_constraint", req.ConflictConstraint})
	}
	if len(req.PostHooks) > 0 {
		encoded, err := json.Marshal(req.PostHooks)
		if err != nil {
			return nil, wrapErrorf(err, "encoding post_hooks")
		}
		fields = append(fields, formField{"post_hooks", string(encoded)})
	}
	if req.DispatchEvents != nil {
		fields = append(fields, formField{"dispatch_events", strconv.FormatBool(*req.DispatchEvents)})
	}
	if req.ApplySaveHooks != nil {
		fields = append(fields, formField{"apply_save_hooks", strconv.FormatBool(*req.ApplySaveHooks)})
	}
	if req.Branch != "" {
		fields = append(fields, formField{"branch", req.Branch})
	}
	if req.DryRun {
		fields = append(fields, formField{"dry_run", "true"})
	}

	job, err := c.submitFileJob(ctx, "/load/", fields, src)
	if err != nil {
		return nil, err
	}

	operation := string(mode) + " " + req.Model
	if req.DryRun {
		operation = "dry-run " + operation
	}
	return c.awaitJob(ctx, job, req.NoWait, WaitOptions{
		PollInterval: req.PollInterval,
		Timeout:      req.Timeout,
		Progress:     req.Progress,
		Operation:    operation,
	})
}

// Validate runs a data file through the loader without committing changes (a
// dry run) and returns the validation outcome. It is equivalent to Load with
// DryRun set; the Mode, ConflictFields, ValidationMode and ApplySaveHooks fields
// apply so the validation matches the load you intend to run.
//
// A run that finds invalid data returns a nil error and a result whose Valid is
// false; use [DryRunResult.Err] to turn that into a [ValidationError]:
//
//	result, err := client.Validate(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: path})
//	if err != nil {
//		return err // the dry run itself could not run
//	}
//	if err := result.Err(); err != nil {
//		return err // the data is invalid; nothing was written
//	}
func (c *Client) Validate(ctx context.Context, req LoadRequest) (*DryRunResult, error) {
	req.DryRun = true
	req.NoWait = false
	job, err := c.Load(ctx, req)
	if err != nil {
		return nil, err
	}
	result, ok := job.DryRunResult()
	if !ok {
		return nil, errorf("dry run job %s completed without a validation result", job.JobID)
	}
	return result, nil
}

// Delete submits a bulk delete job. The data file holds the key values of the
// rows to remove.
func (c *Client) Delete(ctx context.Context, req DeleteRequest) (*Job, error) {
	if req.Model == "" {
		return nil, errorf("model is required")
	}
	if err := validateWait(req.NoWait, req.PollInterval); err != nil {
		return nil, err
	}

	src, err := openUpload(req.DataPath, req.Data, req.Filename, req.DataSize)
	if err != nil {
		return nil, err
	}
	defer func() { _ = src.Close() }()

	fields := []formField{{"model", req.Model}}
	if req.Format != "" {
		fields = append(fields, formField{"format", string(req.Format)})
	}
	if req.CascadeNullableFKs != nil {
		fields = append(fields, formField{"cascade_nullable_fks", strconv.FormatBool(*req.CascadeNullableFKs)})
	}
	if req.CreateChangelogs != nil {
		fields = append(fields, formField{"create_changelogs", strconv.FormatBool(*req.CreateChangelogs)})
	}
	for _, field := range req.KeyFields {
		fields = append(fields, formField{"key_fields", field})
	}
	if len(req.PostHooks) > 0 {
		encoded, err := json.Marshal(req.PostHooks)
		if err != nil {
			return nil, wrapErrorf(err, "encoding post_hooks")
		}
		fields = append(fields, formField{"post_hooks", string(encoded)})
	}
	if req.DispatchEvents != nil {
		fields = append(fields, formField{"dispatch_events", strconv.FormatBool(*req.DispatchEvents)})
	}
	if req.Branch != "" {
		fields = append(fields, formField{"branch", req.Branch})
	}
	if req.DryRun {
		fields = append(fields, formField{"dry_run", "true"})
	}

	job, err := c.submitFileJob(ctx, "/delete/", fields, src)
	if err != nil {
		return nil, err
	}

	operation := "delete " + req.Model
	if req.DryRun {
		operation = "dry-run " + operation
	}
	return c.awaitJob(ctx, job, req.NoWait, WaitOptions{
		PollInterval: req.PollInterval,
		Timeout:      req.Timeout,
		Progress:     req.Progress,
		Operation:    operation,
	})
}

// awaitJob polls a freshly submitted job unless the caller opted out.
func (c *Client) awaitJob(ctx context.Context, job *Job, noWait bool, opts WaitOptions) (*Job, error) {
	c.progressFor(opts.Progress).emit(Progress{
		Event:     EventSubmitted,
		Operation: opts.Operation,
		JobID:     job.JobID,
		Status:    job.Status,
		Job:       job,
	})
	if noWait {
		return job, nil
	}
	if job.JobID == "" {
		return nil, errorf("%s: the server accepted the submission but returned no job_id", opts.Operation)
	}
	return c.WaitForJob(ctx, job.JobID, opts)
}

// validateWait rejects polling settings the wait loop cannot use before any
// request is sent, so a bad setting never leaves a submitted job unpolled.
func validateWait(noWait bool, interval time.Duration) error {
	if noWait {
		return nil
	}
	if interval < 0 {
		return errorf("PollInterval must not be negative, got %s", interval)
	}
	return nil
}
