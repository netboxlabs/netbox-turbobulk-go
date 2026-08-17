package turbobulk

import (
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Default polling behavior, matching the Python client.
const (
	defaultPollInterval = 1 * time.Second
	defaultPollTimeout  = 1 * time.Hour
	// defaultPollFailureGrace is how long a polled job may keep failing to
	// report its status before the poll gives up. The Python client had no
	// equivalent: it abandoned the job on the first failed status read.
	defaultPollFailureGrace = 30 * time.Second
)

// defaultResponseHeaderTimeout caps how long the default client waits for a
// response's headers once the request is fully sent, so a server that accepts
// the connection and never answers cannot hang a call forever. It is not an
// http.Client.Timeout: that would also cap reading the body, and cut off a
// large export download. It is generous because the upload for Load is fully
// sent before this clock starts, and the server may take a while to store the
// file before it answers. WithHTTPClient replaces the default client, and
// this timeout with it. It is also skipped when the program has replaced
// http.DefaultTransport with something other than an *http.Transport.
const defaultResponseHeaderTimeout = 5 * time.Minute

// request accumulates everything an option can set. Exactly one instance is
// built per API call and consumed by the method that owns it.
type request struct {
	// form carries the multipart fields of a Load or Delete. It stays a
	// url.Values rather than becoming a struct like exportBody: the wire format
	// is form-encoded, so a struct would have to be unpacked field by field
	// into exactly this type anyway.
	form url.Values
	// exportBody is the JSON payload of an Export, filled in by the export
	// options and sent as-is.
	exportBody exportBody
	postHooks  map[string]bool

	// mode, validationMode, and dryRun are held as typed fields rather than
	// written straight into form, so validate can check them before anything is
	// sent and the owning method can read one back without parsing a string out
	// of the form it just wrote. The owning method encodes them after validation.
	mode           Mode
	validationMode ValidationMode
	dryRun         bool

	pollInterval     time.Duration
	pollTimeout      time.Duration
	pollFailureGrace time.Duration
	progress         func(Progress)
	wait             bool
	outputPath       string
	includeOptional  bool
	operationLabel   string
}

// newRequest builds a request with the package defaults: polling enabled with
// the default interval and timeout, waiting for job completion.
func newRequest() *request {
	return &request{
		form:             url.Values{},
		pollInterval:     defaultPollInterval,
		pollTimeout:      defaultPollTimeout,
		pollFailureGrace: defaultPollFailureGrace,
		wait:             true,
	}
}

// validate rejects settings the call cannot use. Callers run it before
// sending any request, so a bad setting never leaves a submitted job with no
// one polling it.
//
// The poll settings are checked only when the call waits, since nothing is
// polled otherwise. A non-positive interval would panic in time.NewTicker, and
// a non-positive timeout would put the deadline at the start, so the job would
// never be read.
//
// The enum fields are checked only when the owning method populated them, which
// is how a Load-only value stays out of an Export's validation. A defined type
// is not a substitute for this check: an untyped string constant converts
// implicitly, so WithFormat("PARQUET") compiles and only a check on the value
// catches it.
func (r *request) validate() error {
	if r.wait {
		if r.pollInterval <= 0 {
			return &ValidationError{Msg: fmt.Sprintf("turbobulk: poll interval must be positive, got %s", r.pollInterval)}
		}
		if r.pollTimeout <= 0 {
			return &ValidationError{Msg: fmt.Sprintf("turbobulk: poll timeout must be positive, got %s", r.pollTimeout)}
		}
	}
	if r.mode != "" {
		if err := validateEnum("WithMode", r.mode, modes); err != nil {
			return err
		}
	}
	if r.validationMode != "" {
		if err := validateEnum("WithValidationMode", r.validationMode, validationModes); err != nil {
			return err
		}
	}
	if r.exportBody.Format != "" {
		if err := validateEnum("WithFormat", r.exportBody.Format, formats); err != nil {
			return err
		}
	}
	return nil
}

// clientConfig accumulates what ClientOption values set.
type clientConfig struct {
	baseURL            string
	token              string
	httpClient         *http.Client
	insecureSkipVerify bool
	progress           func(Progress)
}

// Option interfaces, one per call type. Each call accepts only the options
// valid for it, so misapplying an option is a compile error.
type (
	// ClientOption configures a Client at construction time.
	ClientOption interface{ applyClient(*clientConfig) }
	// LoadOption configures a Load or Validate call.
	LoadOption interface{ applyLoad(*request) }
	// DeleteOption configures a Delete call.
	DeleteOption interface{ applyDelete(*request) }
	// ExportOption configures an Export or CheckExportCache call.
	ExportOption interface{ applyExport(*request) }
	// TemplateOption configures a Template call.
	TemplateOption interface{ applyTemplate(*request) }
	// WaitOption configures a WaitForJob call.
	WaitOption interface{ applyWait(*request) }
)

// Option interfaces for the options valid on more than one call type. Naming
// these keeps them out of the signatures that return them: an exported function
// whose result is an anonymous interface literal has no precedent in the
// standard library's public API, reads poorly in godoc, and cannot be referred
// to by a caller writing a wrapper.
//
// Each is a union of the single-call interfaces above and so satisfies every one
// of them. A value of one is therefore usable anywhere its members are accepted,
// and the anonymous interface literals these replaced remain assignable from
// them, so naming them changes no call site.
type (
	// WriteOption configures a call that modifies data: Load, Validate, or
	// Delete.
	WriteOption interface {
		LoadOption
		DeleteOption
	}

	// JobOption configures a call that submits a job: Load, Validate, Delete,
	// Export, or CheckExportCache.
	JobOption interface {
		LoadOption
		DeleteOption
		ExportOption
	}

	// PollOption configures a call that polls a job to completion: Load,
	// Validate, Delete, Export, or WaitForJob.
	PollOption interface {
		LoadOption
		DeleteOption
		ExportOption
		WaitOption
	}

	// ProgressOption configures progress reporting, which can be set per call
	// like a PollOption or client-wide by passing it to New.
	ProgressOption interface {
		ClientOption
		LoadOption
		DeleteOption
		ExportOption
		WaitOption
	}
)

// Adapter types. Each implements the apply* methods for the call types its
// options are valid on, so each option is written exactly once. The names
// correspond to the exported interfaces above: jobOpt satisfies JobOption, and
// so on.
type (
	loadOpt     func(*request) // Load only
	deleteOpt   func(*request) // Delete only
	exportOpt   func(*request) // Export only
	templateOpt func(*request) // Template only
	waitOpt     func(*request) // WaitForJob only
	writeOpt    func(*request) // Load + Delete
	jobOpt      func(*request) // Load + Delete + Export
	pollOpt     func(*request) // Load + Delete + Export + WaitForJob
)

func (f loadOpt) applyLoad(r *request)         { f(r) }
func (f deleteOpt) applyDelete(r *request)     { f(r) }
func (f exportOpt) applyExport(r *request)     { f(r) }
func (f templateOpt) applyTemplate(r *request) { f(r) }
func (f waitOpt) applyWait(r *request)         { f(r) }

func (f writeOpt) applyLoad(r *request)   { f(r) }
func (f writeOpt) applyDelete(r *request) { f(r) }

func (f jobOpt) applyLoad(r *request)   { f(r) }
func (f jobOpt) applyDelete(r *request) { f(r) }
func (f jobOpt) applyExport(r *request) { f(r) }

func (f pollOpt) applyLoad(r *request)   { f(r) }
func (f pollOpt) applyDelete(r *request) { f(r) }
func (f pollOpt) applyExport(r *request) { f(r) }
func (f pollOpt) applyWait(r *request)   { f(r) }

// progressOption is a struct rather than a func adapter because it applies to
// both a request and a clientConfig, which need different method signatures.
type progressOption struct{ fn func(Progress) }

func (o progressOption) applyClient(c *clientConfig) { c.progress = o.fn }
func (o progressOption) applyLoad(r *request)        { r.progress = o.fn }
func (o progressOption) applyDelete(r *request)      { r.progress = o.fn }
func (o progressOption) applyExport(r *request)      { r.progress = o.fn }
func (o progressOption) applyWait(r *request)        { r.progress = o.fn }

// clientOpt adapts a plain function to ClientOption.
type clientOpt func(*clientConfig)

func (f clientOpt) applyClient(c *clientConfig) { f(c) }

// ---- Client options ----

// WithBaseURL sets the NetBox base URL, overriding the NETBOX_URL environment
// variable. Any trailing slash is stripped by New.
func WithBaseURL(u string) ClientOption {
	return clientOpt(func(c *clientConfig) { c.baseURL = u })
}

// WithToken sets the API token, overriding the NETBOX_TOKEN environment
// variable. A token beginning with "nbt_" is sent as a Bearer token; anything
// else is sent as a legacy Token credential.
func WithToken(t string) ClientOption {
	return clientOpt(func(c *clientConfig) { c.token = t })
}

// WithHTTPClient supplies the http.Client used for all requests. The client's
// redirect policy is overridden, because download redirects must be followed
// manually to strip the Authorization header. Its timeouts are used as they
// are: the default client's five-minute response header timeout does not
// apply, so a client with no timeouts can wait on a silent server forever.
// Its transport is used as it is, unless WithInsecureSkipVerify is also given;
// see that option for what it needs from the transport.
func WithHTTPClient(h *http.Client) ClientOption {
	return clientOpt(func(c *clientConfig) { c.httpClient = h })
}

// WithInsecureSkipVerify disables TLS certificate verification. It is the
// equivalent of the Python client's verify_ssl=False and should be used only
// against instances with self-signed certificates.
//
// The relaxed setting is not confined to the NetBox host. Export downloads can be
// served from presigned cloud-storage URLs, and those requests reuse the same
// transport, so certificate verification is disabled for the storage provider as
// well — a host you did not configure and may not control. This matches the Python
// client, which passed verify_ssl to the presigned request too, but it is worth
// knowing before enabling the option outside a lab. The API token is never sent to
// such a host (see Client.getDownload); only the TLS setting carries over.
//
// The option works on a copy of the client's *http.Transport, or of
// http.DefaultTransport when the client has none. When that transport is some
// other http.RoundTripper, such as an otelhttp wrapper, New returns an error
// rather than replace it and lose what it does. In that case, set
// InsecureSkipVerify in the TLS config of the transport the wrapper wraps.
func WithInsecureSkipVerify() ClientOption {
	return clientOpt(func(c *clientConfig) { c.insecureSkipVerify = true })
}

// ---- Load-only options ----

// WithMode sets the load mode. The default is ModeInsert.
func WithMode(mode Mode) LoadOption {
	return loadOpt(func(r *request) { r.mode = mode })
}

// WithConflictFields sets the fields used for upsert conflict detection. Each
// field is sent as a separate form entry, never comma-joined.
func WithConflictFields(fields ...string) LoadOption {
	return loadOpt(func(r *request) {
		for _, f := range fields {
			r.form.Add("conflict_fields", f)
		}
	})
}

// WithConflictConstraint names a database constraint for expression-based
// upsert conflicts. When set, the server ignores conflict fields.
func WithConflictConstraint(name string) LoadOption {
	return loadOpt(func(r *request) { r.form.Set("conflict_constraint", name) })
}

// WithValidationMode sets validation behavior. The default is
// ValidationModeAuto.
func WithValidationMode(mode ValidationMode) LoadOption {
	return loadOpt(func(r *request) { r.validationMode = mode })
}

// WithPostHooks enables or disables individual post-operation hooks. The
// server accepts it on both load and delete.
func WithPostHooks(hooks map[string]bool) WriteOption {
	return writeOpt(func(r *request) { r.postHooks = hooks })
}

// WithApplySaveHooks controls post-merge SQL fixups for computed fields.
// Omitting this option leaves the server default in place.
func WithApplySaveHooks(v bool) LoadOption {
	return loadOpt(func(r *request) { r.form.Set("apply_save_hooks", strconv.FormatBool(v)) })
}

// ---- Delete-only options ----

// WithKeyFields sets the fields identifying rows to delete, defaulting to the
// primary key. Each field is sent as a separate form entry.
func WithKeyFields(fields ...string) DeleteOption {
	return deleteOpt(func(r *request) {
		for _, f := range fields {
			r.form.Add("key_fields", f)
		}
	})
}

// WithCascadeNullableFKs controls whether nullable foreign-key references are
// cleared before deletion. Defaults to true server-side.
func WithCascadeNullableFKs(v bool) DeleteOption {
	return deleteOpt(func(r *request) { r.form.Set("cascade_nullable_fks", strconv.FormatBool(v)) })
}

// ---- Load + Delete options ----

// WithCreateChangelogs controls generation of ObjectChange audit records.
func WithCreateChangelogs(v bool) WriteOption {
	return writeOpt(func(r *request) { r.form.Set("create_changelogs", strconv.FormatBool(v)) })
}

// WithDispatchEvents overrides the server's global event dispatch setting.
// Omitting this option leaves the global configuration in place.
func WithDispatchEvents(v bool) WriteOption {
	return writeOpt(func(r *request) { r.form.Set("dispatch_events", strconv.FormatBool(v)) })
}

// WithDryRun validates the operation without committing any changes.
func WithDryRun() WriteOption {
	return writeOpt(func(r *request) { r.dryRun = true })
}

// ---- Load + Delete + Export options ----

// WithBranch targets a NetBox Branching branch by name.
func WithBranch(name string) JobOption {
	return jobOpt(func(r *request) {
		r.form.Set("branch", name)
		r.exportBody.Branch = name
	})
}

// WithNoWait returns as soon as the job is submitted instead of polling for
// completion. Waiting is the default.
func WithNoWait() JobOption {
	return jobOpt(func(r *request) { r.wait = false })
}

// ---- Export-only options ----

// WithFilters restricts the export to rows matching Django-style filters.
func WithFilters(f map[string]any) ExportOption {
	return exportOpt(func(r *request) { r.exportBody.Filters = f })
}

// WithFields limits the export to the named fields.
func WithFields(fields ...string) ExportOption {
	return exportOpt(func(r *request) { r.exportBody.Fields = fields })
}

// WithIncludeCustomFields controls inclusion of the custom_field_data column.
func WithIncludeCustomFields(v bool) ExportOption {
	return exportOpt(func(r *request) { r.exportBody.IncludeCustomFields = v })
}

// WithIncludeTags controls inclusion of the tags column.
func WithIncludeTags(v bool) ExportOption {
	return exportOpt(func(r *request) { r.exportBody.IncludeTags = v })
}

// WithFormat sets the export format. The default is FormatJSONL.
func WithFormat(f Format) ExportOption {
	return exportOpt(func(r *request) { r.exportBody.Format = f })
}

// WithOutputPath sets where the downloaded export file is written. This is
// client-side only and is never sent to the server. Without it, the file goes
// to a temporary file.
func WithOutputPath(p string) ExportOption {
	return exportOpt(func(r *request) { r.outputPath = p })
}

// WithForceRefresh bypasses the export cache and generates a fresh export.
func WithForceRefresh() ExportOption {
	return exportOpt(func(r *request) { r.exportBody.ForceRefresh = true })
}

// WithCheckCacheOnly reports cache status without creating a job on a miss.
func WithCheckCacheOnly() ExportOption {
	return exportOpt(func(r *request) { r.exportBody.CheckCacheOnly = true })
}

// WithClientCacheKey supplies the caller's cached version key, letting the
// server answer 304 Not Modified when the cached copy is current.
func WithClientCacheKey(k string) ExportOption {
	return exportOpt(func(r *request) { r.exportBody.ClientCacheKey = k })
}

// ---- Polling options (Load + Delete + Export + WaitForJob) ----

// WithPollInterval sets the delay between job status polls. Defaults to one
// second. It must be positive; otherwise the call fails with a
// *ValidationError before sending any request.
func WithPollInterval(d time.Duration) PollOption {
	return pollOpt(func(r *request) { r.pollInterval = d })
}

// WithPollTimeout caps how long a job is polled before the call gives up.
// Defaults to one hour.
//
// The cap is applied as a deadline on the context the status requests are made
// with, so it bounds the call as a whole rather than only the gaps between polls:
// a request still in flight when it expires is cancelled, and the call returns
// then rather than at the next poll. Giving up produces a *ConnectionError
// wrapping context.DeadlineExceeded.
//
// Context cancellation is honored independently; whichever fires first ends the
// poll. It must be positive; otherwise the call fails with a *ValidationError
// before sending any request.
func WithPollTimeout(d time.Duration) PollOption {
	return pollOpt(func(r *request) { r.pollTimeout = d })
}

// WithPollFailureGrace sets how long polling tolerates consecutive failures
// to read a job's status before giving up, defaulting to thirty seconds. Only
// transient failures are tolerated — a transport error, a 429, a 5xx, or the
// 404 a freshly submitted job can return before it becomes readable. An
// authentication failure, an unparseable response, or a canceled context ends
// the poll at once regardless of this setting, as does the poll timeout.
//
// The window is measured from the first failure and resets on every
// successful read, so a long job survives repeated brief outages. A duration
// of zero or less disables tolerance, making the first transient failure
// fatal.
func WithPollFailureGrace(d time.Duration) PollOption {
	return pollOpt(func(r *request) { r.pollFailureGrace = d })
}

// WithProgress installs a callback invoked on each job status change. Passed to
// New it becomes the client-wide default; passed to a call it applies to that
// call only. See LogProgress for a callback that reproduces the Python
// client's verbose output.
func WithProgress(fn func(Progress)) ProgressOption {
	return progressOption{fn: fn}
}

// ---- WaitForJob-only options ----

// WithOperationLabel overrides the human-readable operation name reported to
// the progress callback.
func WithOperationLabel(label string) WaitOption {
	return waitOpt(func(r *request) { r.operationLabel = label })
}

// ---- Template-only options ----

// WithOptionalFields includes nullable fields that have defaults in the
// generated template.
func WithOptionalFields() TemplateOption {
	return templateOpt(func(r *request) { r.includeOptional = true })
}
