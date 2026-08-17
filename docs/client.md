# TurboBulk Client

Go client library for the TurboBulk NetBox plugin.

TurboBulk provides high-performance bulk data operations for NetBox. Both JSONL and Parquet formats are supported—JSONL is easier to create (any language), while Parquet offers faster throughput for large datasets. The library itself has no dependencies beyond the Go standard library; Parquet support lives in the examples module (see [examples/internal/parquetutil](../examples/internal/parquetutil/)).

## Installation

```bash
go get github.com/netboxlabs/netbox-turbobulk-go
```

The package is named `turbobulk`, so that is the identifier you reference after importing the module path above.

## Construction

```go
import "github.com/netboxlabs/netbox-turbobulk-go"

func run() error {
	c, err := turbobulk.New()
	if err != nil {
		return err
	}
	_ = c
	return nil
}
```

`New` reads the base URL and token from `NETBOX_URL` and `NETBOX_TOKEN` when the corresponding option is not supplied. Both are required — `New` returns a `*ValidationError` if either is missing after applying options and environment fallback:

- `"turbobulk: NetBox URL required (use WithBaseURL or set NETBOX_URL)"`
- `"turbobulk: API token required (use WithToken or set NETBOX_TOKEN)"`

### Concurrency and the exported fields

A `Client` is safe for concurrent use by multiple goroutines, **provided its fields are not modified after `New` returns**. `BaseURL` and `Token` are read on every request, and nothing in the package synchronises them, so assigning to either while a call is in flight is a data race rather than a late-applied setting. To target a different instance or use a different token, construct a second client.

Reading them is fine and is why they are exported — `BaseURL` for logging what a program connected to, and both together for issuing a request against a NetBox endpoint the client does not wrap (see `rawRequest` in [example 08](../examples/08-branching-workflow/main.go)).

Printing a client does not reveal the token:

```go
fmt.Printf("%+v\n", c)
// turbobulk.Client{BaseURL: "https://your-instance.cloud.netboxapp.com", Token: redacted (v2, "nbt_" prefix)}
```

`Client` implements `fmt.Stringer`, so `%v`, `%+v`, `%s`, `fmt.Print`, and being logged as a field of a larger struct all redact. It reports whether a token is set and which format it looks like, which is what you need to diagnose a 401 or 403, and neither is secret. `%#v` is the exception — it formats struct fields directly and ignores `Stringer`, so it remains a debugging escape hatch, the same position `net/url.URL` takes with passwords.

### Client options

| Option | Signature | Description |
|--------|-----------|--------------|
| `WithBaseURL` | `func(string) ClientOption` | NetBox base URL, overriding `NETBOX_URL`. Any trailing slash is stripped. |
| `WithToken` | `func(string) ClientOption` | API token, overriding `NETBOX_TOKEN`. A token beginning with `nbt_` is sent as `Bearer`; anything else is sent as legacy `Token`. |
| `WithHTTPClient` | `func(*http.Client) ClientOption` | Supplies the `http.Client` used for all requests. Its redirect policy is overridden, because download redirects must be followed manually to strip the Authorization header. |
| `WithInsecureSkipVerify` | `func() ClientOption` | Disables TLS certificate verification, for instances with self-signed certificates. Also applies to presigned cloud-storage downloads — see the note below. |

A fifth option, `WithProgress`, is also a `ClientOption` — see [Progress Reporting](#progress-reporting) below.

```go
c, err := turbobulk.New(
	turbobulk.WithBaseURL("https://your-instance.cloud.netboxapp.com"),
	turbobulk.WithToken("nbt_your-api-token"),
	turbobulk.WithInsecureSkipVerify(),
)
```

> **Note on `WithInsecureSkipVerify`:** the relaxed setting is not confined to
> your NetBox host. Export downloads can be served from presigned cloud-storage
> URLs, and those requests reuse the same transport, so certificate
> verification is disabled for the storage provider too — a host you did not
> configure and may not control. This matches the Python client's behavior, but
> it is worth knowing before enabling the option outside a lab. Note that the
> API token is never sent to such a host; only the TLS setting carries over.

## Methods

Every method takes `context.Context` first.

### Models

```go
func (c *Client) Models(ctx context.Context) ([]ModelInfo, error)
```

Lists the models TurboBulk can operate on.

```go
models, err := c.Models(ctx)
if err != nil {
	log.Fatal(err)
}
for _, m := range models {
	fmt.Println(m.FullName, m.VerboseName)
}
```

### ModelSchema

```go
func (c *Client) ModelSchema(ctx context.Context, model string) (*ModelSchema, error)
```

Returns the field-level schema for a single model, identified as `"app_label.model_name"`.

```go
schema, err := c.ModelSchema(ctx, "dcim.device")
if err != nil {
	log.Fatal(err)
}
for _, f := range schema.Fields {
	fmt.Printf("%-20s %s\n", f.Name, f.Type)
}
```

### Template

```go
func (c *Client) Template(ctx context.Context, model string, opts ...TemplateOption) (map[string]any, error)
```

Builds a starter row for a model, mapping field names to zero or default values. Foreign-key fields carry the `_id` suffix TurboBulk requires. By default only required fields are included; `WithOptionalFields` adds nullable fields that have defaults.

```go
tmpl, err := c.Template(ctx, "dcim.site")
if err != nil {
	log.Fatal(err)
}
fmt.Println(tmpl)
// e.g. map[name: slug: status:active]

full, err := c.Template(ctx, "dcim.site", turbobulk.WithOptionalFields())
```

### Load

```go
func (c *Client) Load(ctx context.Context, model, dataPath string, opts ...LoadOption) (*JobResult, error)
```

Submits a bulk insert or upsert job for the data file at `dataPath`, which may be JSONL, gzipped JSONL, or Parquet — the server detects the format. By default it polls until the job completes; see `WithNoWait`.

```go
res, err := c.Load(ctx, "dcim.device", "devices.jsonl.gz",
	turbobulk.WithMode(turbobulk.ModeUpsert),
	turbobulk.WithConflictFields("name", "site_id"),
	turbobulk.WithValidationMode(turbobulk.ValidationModeFull),
)
if err != nil {
	log.Fatal(err)
}
if res.Data != nil {
	fmt.Println("Rows affected:", res.Data.RowsAffected)
}
```

### Validate

```go
func (c *Client) Validate(ctx context.Context, model, dataPath string, opts ...LoadOption) (*JobResult, error)
```

Checks a data file without committing changes. It is `Load` with dry-run forced on, and accepts the same `LoadOption` set.

```go
res, err := c.Validate(ctx, "dcim.site", "sites.jsonl.gz")
if err != nil {
	log.Fatal(err)
}
switch {
case res.Data == nil:
	fmt.Println("no validation data returned")
case res.Data.Valid:
	fmt.Println("validation passed")
default:
	fmt.Println("errors:", res.Data.Errors)
}
```

### Delete

```go
func (c *Client) Delete(ctx context.Context, model, dataPath string, opts ...DeleteOption) (*JobResult, error)
```

Submits a bulk delete job. The file at `dataPath` holds the keys identifying rows to remove, defaulting to primary keys; see `WithKeyFields`.

```go
res, err := c.Delete(ctx, "dcim.site", "site_ids.jsonl.gz",
	turbobulk.WithCascadeNullableFKs(true),
)
if err != nil {
	log.Fatal(err)
}
if res.Data != nil {
	fmt.Println("Rows deleted:", res.Data.RowsDeleted)
}
```

### Export

```go
func (c *Client) Export(ctx context.Context, model string, opts ...ExportOption) (*ExportResult, error)
```

Writes NetBox data to a local JSONL or Parquet file. The server caches exports: when nothing has changed since the last identical export it answers immediately with the cached file instead of running a new job.

```go
res, err := c.Export(ctx, "dcim.device",
	turbobulk.WithFilters(map[string]any{"site_id": 1, "status": "active"}),
	turbobulk.WithFields("id", "name", "site_id", "status"),
)
if err != nil {
	log.Fatal(err)
}
fmt.Println("Downloaded to:", res.Path)
```

### CheckExportCache

```go
func (c *Client) CheckExportCache(ctx context.Context, model string, opts ...ExportOption) (*ExportResult, error)
```

Reports whether a cached export exists for the given parameters without creating a job or downloading anything. A thin wrapper over `Export` with `WithCheckCacheOnly` and `WithNoWait` applied.

```go
res, err := c.CheckExportCache(ctx, "dcim.device")
if err != nil {
	log.Fatal(err)
}
if res.Cached {
	fmt.Println("cache is current, no need to re-export")
}
```

### JobStatus

```go
func (c *Client) JobStatus(ctx context.Context, jobID string) (*JobResult, error)
```

Returns the current status of a bulk operation job.

```go
res, err := c.JobStatus(ctx, jobID)
if err != nil {
	log.Fatal(err)
}
fmt.Println("Status:", res.Status)
```

### WaitForJob

```go
func (c *Client) WaitForJob(ctx context.Context, jobID string, opts ...WaitOption) (*JobResult, error)
```

Polls a job until it reaches a terminal state. A job that ends in the errored or failed state returns `*JobFailedError` carrying the full result. Polling stops at the earlier of the poll timeout (one hour by default) and the context's deadline.

A status read that fails transiently does not abandon the job. A transport error, a 429, a 5xx, or the 404 a freshly submitted job can briefly return is retried on the next poll tick, for up to thirty seconds of consecutive failures by default — see `WithPollFailureGrace`. Failures that a retry cannot fix end the poll at once: an authentication failure, a response the client cannot parse, and a canceled context. When the grace window does close, the error is a `*ConnectionError` wrapping the last failure, so `errors.As` still reaches the underlying `*HTTPError`.

```go
res, err := c.WaitForJob(ctx, jobID,
	turbobulk.WithPollInterval(2*time.Second),
	turbobulk.WithPollTimeout(10*time.Minute),
	turbobulk.WithPollFailureGrace(2*time.Minute), // ride out a NetBox restart
)
if err != nil {
	log.Fatal(err)
}
fmt.Println("Final status:", res.Status)
```

### RESTGet

```go
func (c *Client) RESTGet(ctx context.Context, endpoint string, params url.Values) (map[string]any, error)
```

Issues a GET against the NetBox REST API and returns the decoded JSON object. The endpoint is relative to the base URL, with or without a leading slash.

```go
page, err := c.RESTGet(ctx, "/api/dcim/sites/", url.Values{"limit": {"1"}})
if err != nil {
	log.Fatal(err)
}
fmt.Println("Total sites:", page["count"])
```

### RESTGetAll

```go
func (c *Client) RESTGetAll(ctx context.Context, endpoint string, params url.Values) ([]map[string]any, error)
```

Retrieves every page of a paginated NetBox REST endpoint and returns the concatenated results.

Pages default to 1000 rows, NetBox's maximum. A `limit` in `params` sets the page size; it does not cap the result set. `RESTGetAll` returns every row or an error, never a partial result. It fails with a `*ValidationError` if a page is malformed, or if the server's `next` URL has no offset, does not parse, or repeats an offset already requested.

```go
sites, err := c.RESTGetAll(ctx, "/api/dcim/sites/", url.Values{"status": {"active"}})
if err != nil {
	log.Fatal(err)
}
fmt.Println("Active sites:", len(sites))
```

### ContentTypeID

```go
func (c *Client) ContentTypeID(ctx context.Context, appLabel, model string) (int, error)
```

Resolves a model's ContentType primary key, which generic foreign keys such as `CableTermination.termination_type` require.

The response must hold exactly one result, and its `app_label` and `model` must match the request. Otherwise `ContentTypeID` returns a `*ValidationError`. This catches a NetBox version that ignores the filter params and returns an unfiltered page.

```go
ctID, err := c.ContentTypeID(ctx, "dcim", "device")
if err != nil {
	log.Fatal(err)
}
fmt.Println("ContentType ID:", ctID)
```

## Option Catalog

Options are Go interfaces with a single unexported method, so each option is only valid on the call types that implement it. Passing an option to the wrong call — `turbobulk.WithMode(turbobulk.ModeUpsert)` to `Delete`, say — is a **compile error**, not a runtime one; the compiler reports that the value does not implement `DeleteOption`.

There is one interface per call type, plus a named union for each set of options valid on more than one:

| Type | Valid on | Returned by |
|---|---|---|
| `ClientOption` | `New` | `WithBaseURL`, `WithToken`, `WithHTTPClient`, `WithInsecureSkipVerify` |
| `LoadOption` | `Load`, `Validate` | `WithMode`, `WithConflictFields`, `WithConflictConstraint`, `WithValidationMode`, `WithApplySaveHooks` |
| `DeleteOption` | `Delete` | `WithKeyFields`, `WithCascadeNullableFKs` |
| `ExportOption` | `Export`, `CheckExportCache` | `WithFilters`, `WithFields`, `WithIncludeCustomFields`, `WithIncludeTags`, `WithFormat`, `WithOutputPath`, `WithForceRefresh`, `WithCheckCacheOnly`, `WithClientCacheKey` |
| `TemplateOption` | `Template` | `WithOptionalFields` |
| `WaitOption` | `WaitForJob` | `WithOperationLabel` |
| `WriteOption` | `Load`, `Validate`, `Delete` | `WithPostHooks`, `WithCreateChangelogs`, `WithDispatchEvents`, `WithDryRun` |
| `JobOption` | the above plus `Export`, `CheckExportCache` | `WithBranch`, `WithNoWait` |
| `PollOption` | the above plus `WaitForJob` | `WithPollInterval`, `WithPollTimeout` |
| `ProgressOption` | the above plus `New` | `WithProgress` |

Each union satisfies every interface it is built from, so a `PollOption` can be passed to any of the four calls that poll, and stored in a `[]LoadOption` alongside Load-only options.

| Option | Load | Delete | Export | Template | Wait | Client |
|---|---|---|---|---|---|---|
| `WithMode` | yes | — | — | — | — | — |
| `WithConflictFields` | yes | — | — | — | — | — |
| `WithConflictConstraint` | yes | — | — | — | — | — |
| `WithValidationMode` | yes | — | — | — | — | — |
| `WithPostHooks` | yes | yes | — | — | — | — |
| `WithApplySaveHooks` | yes | — | — | — | — | — |
| `WithKeyFields` | — | yes | — | — | — | — |
| `WithCascadeNullableFKs` | — | yes | — | — | — | — |
| `WithCreateChangelogs` | yes | yes | — | — | — | — |
| `WithDispatchEvents` | yes | yes | — | — | — | — |
| `WithDryRun` | yes | yes | — | — | — | — |
| `WithBranch` | yes | yes | yes | — | — | — |
| `WithNoWait` | yes | yes | yes | — | — | — |
| `WithFilters` | — | — | yes | — | — | — |
| `WithFields` | — | — | yes | — | — | — |
| `WithIncludeCustomFields` | — | — | yes | — | — | — |
| `WithIncludeTags` | — | — | yes | — | — | — |
| `WithFormat` | — | — | yes | — | — | — |
| `WithOutputPath` | — | — | yes | — | — | — |
| `WithForceRefresh` | — | — | yes | — | — | — |
| `WithCheckCacheOnly` | — | — | yes | — | — | — |
| `WithClientCacheKey` | — | — | yes | — | — | — |
| `WithPollInterval` | yes | yes | yes | — | yes | — |
| `WithPollTimeout` | yes | yes | yes | — | yes | — |
| `WithPollFailureGrace` | yes | yes | yes | — | yes | — |
| `WithProgress` | yes | yes | yes | — | yes | yes |
| `WithOperationLabel` | — | — | — | — | yes | — |
| `WithOptionalFields` | — | — | — | yes | — | — |
| `WithBaseURL` | — | — | — | — | — | yes |
| `WithToken` | — | — | — | — | — | yes |
| `WithHTTPClient` | — | — | — | — | — | yes |
| `WithInsecureSkipVerify` | — | — | — | — | — | yes |

If a table cell looks wrong for something you're trying to do, that "—" is the compiler's answer too: the option's type simply doesn't implement the interface that call's `opts ...XOption` parameter expects.

## Types

### Enumerated values

Parameters with a fixed set of legal values are defined types with typed constants, so the options are discoverable from the type rather than from prose.

```go
type Mode string
const (
	ModeInsert Mode = "insert" // default
	ModeUpsert Mode = "upsert"
)

type ValidationMode string
const (
	ValidationModeNone ValidationMode = "none"
	ValidationModeAuto ValidationMode = "auto" // default
	ValidationModeFull ValidationMode = "full"
)

type Format string
const (
	FormatJSONL   Format = "jsonl" // default
	FormatParquet Format = "parquet"
)
```

Note that a defined type does not catch a mistyped literal: Go converts an untyped string constant implicitly, so `WithFormat("PARQUET")` compiles. The value is therefore validated before the request is sent, and an unknown one returns a `*ValidationError` naming the option and listing the legal values:

```
turbobulk: WithFormat: unknown value "PARQUET", want one of "jsonl", "parquet"
```

Prefer the constants anyway — they are what makes the set discoverable, and they keep a value from being carried into the wrong parameter.

### Status

The state of a job, in `JobResult.Status` and `Progress.Status`.

```go
type Status string
const (
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusCompleted Status = "completed"
	StatusErrored   Status = "errored"
	StatusFailed    Status = "failed"
)

func (s Status) IsTerminal() bool // completed, errored, or failed
func (s Status) IsFailure() bool  // errored or failed
```

`Status` is received rather than sent, so the server owns the set: a status a later server version introduces decodes unchanged instead of being rejected. Use `IsTerminal` and `IsFailure` rather than enumerating the constants, so an unfamiliar status is treated as still running instead of matching a failure branch.

### JobResult

The status and outcome of a bulk operation job, returned by `Load`, `Validate`, `Delete`, `JobStatus`, and `WaitForJob`.

```go
type JobResult struct {
	JobID           string
	Name            string
	Status          Status
	User            string
	Error           string
	StatusURL       string
	Message         string
	Created         *time.Time
	Started         *time.Time
	Completed       *time.Time
	DurationSeconds *float64
	DryRun          bool
	Data            *JobData
	Raw             map[string]json.RawMessage
}
```

### JobData

The operation-specific payload of a `JobResult`. **`Data` can be `nil`** — which fields are populated depends on the operation and on whether it was a dry run — so always check before dereferencing:

```go
if res.Data != nil {
	fmt.Println(res.Data.RowsInserted)
}
```

```go
type JobData struct {
	Model              string
	Mode               string
	RowsProcessed      int
	RowsInserted       int
	RowsUpdated        int
	RowsDeleted        int
	RowsAffected       int
	TagsProcessed      int
	DryRun             bool
	Valid              bool
	Success            bool
	Rows               int
	FKsWouldNullify    int
	Errors             []any
	Warnings           []any
	PostHooks          map[string]PostHookResult
	EventDispatchJobID string
	FileURL            string
	FilePath           string
	Error              *JobError
	Raw                map[string]json.RawMessage
}
```

### ExportResult

The outcome of an export. It embeds `JobResult` because an export returns either a job result (cache miss, HTTP 202) or a bare cache descriptor (cache hit, HTTP 200) from the same call.

```go
type ExportResult struct {
	JobResult

	Cached         bool
	CacheKey       string
	CacheCreatedAt *time.Time
	DownloadURL    string
	FileSizeBytes  int64
	RowCount       int
	DataChanged    bool

	StatusCode int    // set by the client: 200 cache hit, 202 new job, 304 cache current
	Path       string // where the file was written locally; empty if nothing was downloaded
}
```

### ModelSchema

The field-level schema of a single model, returned by `ModelSchema` and consumed internally by `Template`.

```go
type ModelSchema struct {
	AppLabel             string
	ModelName            string
	DBTable              string
	VerboseName          string
	Fields               []SchemaField
	PrimaryKeyField      string
	UniqueConstraints    [][]string
	SupportsCustomFields bool
	SupportsTags         bool
	Raw                  map[string]json.RawMessage
}
```

### The `Raw` escape hatch

Every response type carries a `Raw map[string]json.RawMessage` field holding every key the server sent, including ones not modeled above. When the server adds a field this client doesn't yet know about, or you need a value the typed struct doesn't expose, decode it out of `Raw` yourself:

```go
var changelogsCreated int
if raw, ok := res.Data.Raw["changelogs_created"]; ok {
	var n float64 // JSON numbers decode as float64
	if err := json.Unmarshal(raw, &n); err == nil {
		changelogsCreated = int(n)
	}
}
```

## Errors

Every error this package returns unwraps to the sentinel `ErrTurboBulk`, which serves the purpose the Python client's `TurboBulkError` base class did:

```go
var ErrTurboBulk = errors.New("turbobulk: client error")
```

`errors.Is(err, turbobulk.ErrTurboBulk)` matches any client error; `errors.As` reaches a specific type. There are five concrete error types:

| Type | Reports | Notable fields |
|------|---------|-----------------|
| `*AuthError` | HTTP 401/403 from **NetBox**, on a request that carried the configured token, that is an authentication or authorization failure | `StatusCode`, `Detail`, `Hint` (v2-token guidance) |
| `*JobFailedError` | A bulk job that finished `errored` or `failed` | `Msg`, `Result *JobResult` |
| `*ValidationError` | A request that couldn't be built, or a response that didn't match its documented shape; also a dry-run/pre-validation rejection | `Msg`, `Err error` (the underlying cause, when there is one) |
| `*ConnectionError` | A transport-level failure | `Op`, `Err error` (unwraps further, so `errors.Is(err, context.DeadlineExceeded)` works through it) |
| `*HTTPError` | Any other non-2xx response, including **every** failure from a presigned cloud-storage download | `StatusCode`, `Status`, `Body []byte` |

A 401 or 403 is only an `*AuthError` when it came from NetBox. An export download whose URL names a cloud-storage host is sent without the Authorization header — the credential is decided by the host, so this holds whether NetBox redirected there or handed back the presigned URL directly. A 403 from storage therefore means the URL expired or the provider rejected the signature, nothing to do with your token, which was never sent. Those arrive as `*HTTPError` carrying the provider's own explanation:

```
turbobulk: HTTP 403 Forbidden: <?xml version="1.0"?> <Error><Code>AccessDenied</Code> <Message>Request has expired</Message> </Error>
```

The fix for that is to re-export, not to rotate a credential.

```go
res, err := c.Load(ctx, "dcim.site", "sites.jsonl.gz")
if err != nil {
	var jobErr *turbobulk.JobFailedError
	var authErr *turbobulk.AuthError
	var httpErr *turbobulk.HTTPError
	switch {
	case errors.As(err, &jobErr):
		fmt.Println("job failed:", jobErr)
		if jobErr.Result != nil && jobErr.Result.Data != nil {
			fmt.Printf("details: %+v\n", jobErr.Result.Data.Error)
		}
	case errors.As(err, &authErr):
		fmt.Println("authentication problem:", authErr)
	case errors.As(err, &httpErr):
		fmt.Println("HTTP error:", httpErr)
	case errors.Is(err, turbobulk.ErrTurboBulk):
		fmt.Println("client error:", err)
	default:
		fmt.Println("unexpected error:", err)
	}
}
```

## Progress Reporting

`WithProgress` installs a callback invoked on each job status change. Passed to `New` it becomes the client-wide default; passed to a call it applies to that call only.

```go
type Progress struct {
	Operation string // e.g. "insert dcim.site"
	JobID     string
	Status    Status
	Elapsed   time.Duration
	Result    *JobResult // set only on the terminal event (completed, errored, or failed); nil before
}
```

`LogProgress(w io.Writer) func(Progress)` returns a callback that writes human-readable lines to `w`, reproducing the output the Python client printed when `verbose` was set:

```go
c, err := turbobulk.New(turbobulk.WithProgress(turbobulk.LogProgress(os.Stdout)))
```

Or scoped to a single call:

```go
res, err := c.Load(ctx, "dcim.device", "devices.jsonl.gz",
	turbobulk.WithProgress(func(p turbobulk.Progress) {
		fmt.Printf("[%.1fs] %s: %s\n", p.Elapsed.Seconds(), p.Operation, p.Status)
	}),
)
```

## Python-to-Go Migration

### Method names

| Python | Go |
|---|---|
| `get_models()` | `Models(ctx)` |
| `get_model_schema(model)` | `ModelSchema(ctx, model)` |
| `get_template(model, include_optional)` | `Template(ctx, model, WithOptionalFields())` |
| `load(...)` | `Load(ctx, model, path, ...)` |
| `validate(...)` | `Validate(ctx, model, path, ...)` |
| `delete(...)` | `Delete(ctx, model, path, ...)` |
| `export(...)` | `Export(ctx, model, ...)` |
| `check_export_cache(...)` | `CheckExportCache(ctx, model, ...)` |
| `get_job_status(job_id)` | `JobStatus(ctx, jobID)` |
| `_wait_for_job(...)` | `WaitForJob(ctx, jobID, ...)` — newly exported |
| `_download_export_file(...)` | unexported `downloadExportFile` |
| `rest_get(endpoint, params)` | `RESTGet(ctx, endpoint, params)` |
| `rest_get_all(endpoint, params)` | `RESTGetAll(ctx, endpoint, params)` |
| `get_content_type_id(app, model)` | `ContentTypeID(ctx, app, model)` |

### Parameters

| Python | Go |
|---|---|
| `verbose=True` | `WithProgress(fn)` (or `WithProgress(LogProgress(w))` to reproduce the old printed output) |
| `wait=False` | `WithNoWait()` |
| `timeout=3600` | `WithPollTimeout(time.Duration)` |
| `poll_interval=1.0` | `WithPollInterval(time.Duration)` |
| _(no equivalent)_ | `WithPollFailureGrace(time.Duration)` — the Python client abandoned a job on its first failed status read |
| `dispatch_events=None` | omit `WithDispatchEvents` entirely — the server keeps its global configuration |
| `apply_save_hooks=None` | omit `WithApplySaveHooks` entirely — the server keeps its default |

The last two matter: in Python, `None` is a third state distinct from `True`/`False`. Go has no `*bool` in the option signature — `WithDispatchEvents(bool)` and `WithApplySaveHooks(bool)` always set an explicit value, and the "use the server default" state is expressed by not calling the option at all, not by passing a special value.
