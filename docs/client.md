# TurboBulk Go Client

`github.com/netboxlabs/netbox-turbobulk-go` is the official Go client for the TurboBulk
NetBox plugin. The root module depends only on the standard library and supports Go 1.22+;
Parquet support is an optional nested module.

```bash
go get github.com/netboxlabs/netbox-turbobulk-go           # the client
go get github.com/netboxlabs/netbox-turbobulk-go/parquet   # optional Parquet helpers (Go 1.24+)
```

```go
import turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
```

Everything below is also in the [package reference](https://pkg.go.dev/github.com/netboxlabs/netbox-turbobulk-go).

## Quick start

```go
client, err := turbobulk.New(
	turbobulk.WithBaseURL("https://your-instance.cloud.netboxapp.com"), // or NETBOX_URL
	turbobulk.WithToken("nbt_..."),                                      // or NETBOX_TOKEN
)

// Validate before loading
result, err := client.Validate(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: "sites.jsonl.gz"})
if err == nil && !result.Valid {
	for _, issue := range result.Errors {
		fmt.Println(issue)
	}
}

// Bulk insert (JSONL, gzipped JSONL or Parquet; format detected from the file)
job, err := client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: "sites.jsonl.gz"})
fmt.Printf("Inserted %d rows\n", job.Data.RowsInserted)

// Bulk upsert (insert or update on conflict)
job, err = client.Load(ctx, turbobulk.LoadRequest{
	Model: "dcim.device", DataPath: "devices.jsonl.gz",
	Mode: turbobulk.ModeUpsert, ConflictFields: []string{"name", "site_id"},
})

// Bulk delete
job, err = client.Delete(ctx, turbobulk.DeleteRequest{Model: "dcim.site", DataPath: "site_ids.jsonl.gz"})

// Bulk export (gzipped JSONL by default)
export, err := client.Export(ctx, turbobulk.ExportRequest{Model: "dcim.device", Filters: map[string]any{"site_id": 1}})
fmt.Println(export.Path, export.RowCount)
```

## Configuration

`New` takes functional options. Only the base URL and token are required, and both fall
back to the environment.

```go
client, err := turbobulk.New(
	turbobulk.WithBaseURL(url),
	turbobulk.WithToken(token),
	turbobulk.WithUserAgent("inventory-sync/2.1"),
	turbobulk.WithRequestTimeout(2*time.Minute),
	turbobulk.WithUploadTimeout(time.Hour),
	turbobulk.WithDownloadTimeout(time.Hour),
	turbobulk.WithRetryOptions(func(p *turbobulk.RetryPolicy) { p.MaxAttempts = 8; p.Backoff = 2 * time.Second }),
	turbobulk.WithPollBackoff(turbobulk.PollBackoff{Initial: 500 * time.Millisecond, Max: 10 * time.Second}),
	turbobulk.WithPollFailureGrace(time.Minute),
	turbobulk.WithProgress(turbobulk.LogProgress(os.Stderr)),
	turbobulk.WithLogger(slog.Default()),
)
```

| Option | Default | Purpose |
|---|---|---|
| `WithBaseURL(url)` | `$NETBOX_URL` | NetBox base URL; `http://` or `https://`, trailing slash optional |
| `WithToken(token)` | `$NETBOX_TOKEN` | API token. `nbt_…` tokens are sent as `Bearer`, legacy tokens as `Token` |
| `WithUserAgent(app)` | `netbox-turbobulk-go/<version>` | Prepends your application name: `app netbox-turbobulk-go/<version>` |
| `WithHTTPClient(*http.Client)` | pooled transport, 16 idle conns/host | Custom transport (proxies, mTLS, instrumentation). Leave `Timeout` zero and use the options below |
| `WithInsecureSkipVerify(true)` | off | Skip TLS verification (development only) |
| `WithRequestTimeout(d)` | 120s | Per-attempt bound on JSON calls and status polls |
| `WithUploadTimeout(d)` | 30m | Bound on one load/delete submission (the upload itself) |
| `WithDownloadTimeout(d)` | 30m | Bound on one export download |
| `WithRetry(policy)` | 6 attempts, 1s→30s exponential with jitter, 429/502/503/504 + transport errors, honours `Retry-After` up to `MaxBackoff` | Replace the retry policy for idempotent calls; the struct is taken literally, so start from `DefaultRetryPolicy()` |
| `WithRetryOptions(func(*RetryPolicy))` | the default policy | Adjust one or two fields of the default policy |
| `WithoutRetry()` | — | Exactly one attempt per request |
| `WithPollBackoff(b)` | ¼ interval → 4× interval, ×1.5 | Delay growth between job status polls |
| `WithPollFailureGrace(d)` | 30s | How long transient poll failures (5xx, 429, network) are tolerated before `WaitForJob` gives up |
| `WithProgress(fn)` | none | Default progress callback for every operation |
| `WithLogger(*slog.Logger)` | discard | Library diagnostics (retries, redirects, polls) at debug level |

Negative durations remove the library's own bound, leaving only the caller's context.
`client.String()` describes the configuration with the token redacted.

### Contexts and timeouts

Every method takes a `context.Context`. Cancellation stops polling and downloads
immediately; the server-side job keeps running. Three timeouts bound individual requests
(request, upload, download); the per-operation `Timeout` field on `LoadRequest`,
`DeleteRequest`, `ExportRequest` and `WaitOptions` bounds how long the client waits for the
*job* (default one hour, `DefaultJobTimeout`). When that expires the error wraps both
`ErrTimeout` and `context.DeadlineExceeded`.

### Retries

Retries apply only to calls that are safe to repeat: GETs, status polls and export
submissions (the server dedupes exports). Load and delete submissions are sent exactly once,
because the request body streams the data file and a second attempt could double-write.
A retry never fires once the request's own timeout has elapsed, so a slow server surfaces as
a timeout rather than being hammered. Transport failures after retries are returned as
`*ConnectionError` with `Attempts` set.

## Operations

| Operation | Method | Returns |
|---|---|---|
| List models | `Models(ctx)` | `[]Model` |
| Describe a model | `ModelSchema(ctx, "dcim.site")` | `*Schema` |
| Starter row | `Template(ctx, model, includeOptional)` | `Template` |
| Insert / upsert | `Load(ctx, LoadRequest)` | `*Job` |
| Dry run | `Validate(ctx, LoadRequest)` | `*DryRunResult` |
| Delete | `Delete(ctx, DeleteRequest)` | `*Job` |
| Export | `Export(ctx, ExportRequest)` | `*ExportResult` |
| Cache probe | `CheckExportCache(ctx, ExportRequest)` | `*ExportResult` |
| Job status | `GetJob(ctx, id)` / `WaitForJob(ctx, id, WaitOptions)` | `*Job` |
| Download | `Download(ctx, url, path)` / `DownloadJob(ctx, job, path)` | path written |

Request structs leave anything unset to the **server default**. Boolean switches whose
default lives in the server's `PLUGINS_CONFIG` are `*bool`, so "not specified" is distinct
from `false`; set them with `turbobulk.Bool(v)`.

### Models, schemas and templates

```go
models, _ := client.Models(ctx)
for _, m := range models {
	fmt.Println(m.FullName, "writable:", m.Writable(), "tags:", m.SupportsTags)
}

schema, _ := client.ModelSchema(ctx, "dcim.device")
for _, f := range schema.Fields {
	if f.Required() {
		fmt.Printf("%-18s %s\n", f.ColumnName(), f.JSONLType) // site_id integer, ...
	}
}
fmt.Println(schema.UniqueConstraints) // [[name site tenant] ...] → candidate ConflictFields

tmpl, _ := client.Template(ctx, "dcim.device", false)
row := tmpl.Map()                 // ordered template as a map with example values
row["name"], row["site_id"] = "sw-1", 12
```

`Model.WriteDenied` and `Model.ExportOnly` flag models the server will refuse to load
(for example `users.token`, and the private port-mapping tables that can only be exported).
`Field.ColumnName()` returns the data-file column name: `site_id` for the `site` foreign key.
`Field.Choices` and `Field.ChoiceLabels` list valid values for choice fields.

### Load (insert and upsert)

```go
job, err := client.Load(ctx, turbobulk.LoadRequest{
	Model:              "dcim.device",
	DataPath:           "devices.jsonl.gz",          // or Data: reader + Filename
	Mode:               turbobulk.ModeUpsert,         // ModeInsert is the default
	ConflictFields:     []string{"name", "site_id"},  // upsert key (server default: primary key)
	ConflictConstraint: "",                           // or a named unique constraint, overrides ConflictFields
	ValidationMode:     turbobulk.ValidationAuto,     // ValidationNone | ValidationAuto | ValidationFull
	PostHooks:          map[string]bool{turbobulk.HookRebuildCablePaths: false},
	CreateChangelogs:   turbobulk.Bool(true),         // server default true
	DispatchEvents:     turbobulk.Bool(false),        // nil = server's global setting
	ApplySaveHooks:     turbobulk.Bool(true),         // server default false
	Branch:             "",                           // netbox-branching branch name
	Progress:           turbobulk.LogProgress(os.Stdout),
})
if err != nil {
	return err
}
fmt.Printf("%d inserted, %d updated, %d tags, %d changelogs in %s\n",
	job.Data.RowsInserted, job.Data.RowsUpdated, job.Data.TagsProcessed,
	job.Data.ChangelogsCreated, job.Duration())
```

`Load` waits for the job by default and returns the completed `*Job`. Set `NoWait: true`
to get the submission back immediately and finish with `WaitForJob`. `PollInterval` and
`Timeout` tune the wait per call.

Data can come from any `io.Reader` instead of a file; the server detects gzip and Parquet
from the bytes, so `Filename` only needs a sensible extension:

```go
pr, pw := io.Pipe()
go func() {
	w := turbobulk.NewJSONLWriter(pw)
	for row := range source {
		w.Encode(row)
	}
	w.Close()
	pw.Close()
}()
job, err := client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.interface", Data: pr, Filename: "interfaces.jsonl"})
// Data is consumed but never closed: the caller owns the reader.
```

Uploads stream; nothing is buffered in memory regardless of file size.

The returned `Job` carries the server's result in `job.Data` (`*JobData`):

| Field | Meaning |
|---|---|
| `RowsProcessed`, `RowsInserted`, `RowsUpdated` | Load counters (loads do not report `RowsAffected`) |
| `RowsDeleted`, `FKsNullified` | Delete counters |
| `RowsExported` | Export counter |
| `TagsProcessed`, `ChangelogsCreated`, `SaveHooksApplied` | Side effects performed |
| `PostHooks` | `map[string]PostHookResult`: `Success`, `Skipped`, `Reason`, `Message`, `Error`, plus `Int("reindexed")` for hook-specific counters |
| `EventDispatchJobID`, `EventDispatchNote` | Event pipeline hand-off, or why it was skipped (branches) |
| `PreValidation`, `FullValidation` | Raw validation summaries |
| `Valid`, `Rows`, `Errors`, `Warnings`, `FKsWouldNullify` | Dry-run results (see `Job.DryRunResult`) |
| `Raw` | The undecoded payload; `Get`, `Int`, `String` read fields this struct does not model |

### Validate (dry run)

`Validate` is `Load` with `DryRun: true` that waits and unpacks the result:

```go
result, err := client.Validate(ctx, turbobulk.LoadRequest{
	Model: "ipam.ipaddress", DataPath: "ips.jsonl.gz", Mode: turbobulk.ModeUpsert, ConflictFields: []string{"address"},
})
if err != nil {
	return err // transport, auth, or the job itself failed
}
fmt.Printf("%d rows, valid=%v\n", result.Rows, result.Valid)
for _, issue := range result.Errors {
	// "row 3: pre_validation: Duplicate IP address 10.0.0.10 in batch"
	fmt.Println(issue, "rule:", issue.Rule)
}
if err := result.Err(); err != nil {
	return err // *ValidationError, errors.Is(err, turbobulk.ErrValidation)
}
```

Nothing is written. Pre-validation summaries are flattened so `Errors` holds one `Issue`
per offending row with `Row`, `Rule`, `Severity`, `Message`; `RowNumber()` parses the row
as an integer. `Warnings` holds severity-`warning` findings. A dry run that hits a
database-level problem (bad cidr, FK violation) is reported the same way, with the server's
parsed error as the issue.

Full validation (`ValidationFull`) runs Django `full_clean()` after the merge, so it only
applies to real loads; a dry run with `ValidationFull` reports pre-validation findings only.

### Delete

```go
job, err := client.Delete(ctx, turbobulk.DeleteRequest{
	Model:              "dcim.rack",
	DataPath:           "rack_ids.jsonl.gz",             // {"id": 123} per line by default
	KeyFields:          []string{"name", "site_id"},     // delete by natural key instead of pk
	CascadeNullableFKs: turbobulk.Bool(true),            // clear nullable FKs that point at the rows (server default true)
	CreateChangelogs:   turbobulk.Bool(true),
	DryRun:             false,
})
fmt.Printf("%d deleted, %d references cleared\n", job.Data.RowsDeleted, job.Data.FKsNullified)
```

A row referenced by a non-nullable foreign key (a site that still has devices) fails the
whole job with a `*JobFailedError` whose `ErrorType()` is `foreign_key`; nothing is deleted.
With `DryRun: true` the result reports `Rows` and `FKsWouldNullify` via `job.DryRunResult()`.

Delete files without the key column match nothing and complete with `RowsDeleted == 0`;
operators can make that an error with the server's `error_on_empty_delete` guardrail.

### Exports and the cache

```go
export, err := client.Export(ctx, turbobulk.ExportRequest{
	Model:               "dcim.device",
	Filters:             map[string]any{"site__slug": "ams1", "status": "active"}, // Django ORM lookups
	Fields:              []string{"id", "name", "serial", "site_id"},
	IncludeCustomFields: turbobulk.Bool(true), // server default true
	IncludeTags:         turbobulk.Bool(true), // server default true
	Format:              turbobulk.FormatJSONL, // or FormatParquet
	OutputPath:          "devices.jsonl.gz",    // empty → temp file, path in export.Path
})
rows, err := turbobulk.ReadJSONL[map[string]any](export.Path)
```

`ExportResult`:

| Field | Meaning |
|---|---|
| `Path` | Local file (written atomically via `.part` + rename); empty with `NoDownload` or `NotModified` |
| `RowCount`, `FileSizeBytes` | Size of the export |
| `Cached` | Served from the server cache (no job ran) |
| `NotModified` | Server answered `304`: your copy identified by `ClientCacheKey`+`ClientCacheVersion` is current |
| `CacheKey`, `CacheVersion`, `CacheCreatedAt`, `CacheStored` | Cache identity of this export; persist key and version with the file |
| `DataChanged`, `Message` | From a `CheckExportCache` miss |
| `JobID`, `Job`, `Status` | The job, when one ran |
| `DownloadURL` | Where the file can be fetched (`Download`) |

The server caches exports per request shape and invalidates when the model's data changes.
Three ways to exploit that:

```go
req := turbobulk.ExportRequest{Model: "dcim.device", Fields: []string{"id", "name", "serial"}}

// 1. Repeat requests are served from cache.
first, _ := client.Export(ctx, req)   // first.Cached == false, a job ran
again, _ := client.Export(ctx, req)   // again.Cached == true, no job

// 2. Conditional request: 304 when your copy is still current, nothing downloaded.
req.ClientCacheKey, req.ClientCacheVersion = again.CacheKey, again.CacheVersion
cond, _ := client.Export(ctx, req)
if cond.NotModified { /* keep using the local file */ }

// 3. Ask without transferring anything.
probe, _ := client.CheckExportCache(ctx, req)
if !probe.Cached { /* probe.DataChanged, probe.Message */ }

// Bypass the cache entirely.
fresh, _ := client.Export(ctx, turbobulk.ExportRequest{Model: "dcim.device", ForceRefresh: true})
```

`Branch` exports read the branch schema and always run a job (branch exports bypass the
cache). `NoWait` returns the submission for a manual `WaitForJob` + `DownloadJob`;
`NoDownload` leaves `DownloadURL` for a later `Download`.

Exports encode `custom_field_data` as a JSON **string** (the same representation Parquet
uses), so decode it a second time:

```go
var cf map[string]any
json.Unmarshal([]byte(row["custom_field_data"].(string)), &cf)
```

### Downloads

`Download(ctx, url, outputPath)` fetches an export file to disk and returns the path written
(a temporary file with the right extension when `outputPath` is empty). It carries the
token only to the TurboBulk endpoint; a `302` to object storage (S3, GCS, Azure) or the JSON
`download_url` envelope older servers return is followed **without** the `Authorization`
header, with a bounded hop count. `DownloadJob(ctx, job, outputPath)` does the same for a
completed export job. Files are written to `<path>.part` and renamed, so an interrupted
download never leaves a truncated file in place.

### Jobs

```go
submitted, _ := client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: path, NoWait: true})

job, err := client.WaitForJob(ctx, submitted.JobID, turbobulk.WaitOptions{
	PollInterval: time.Second,
	Timeout:      30 * time.Minute,
	Backoff:      &turbobulk.PollBackoff{Initial: 250 * time.Millisecond, Max: 5 * time.Second, Factor: 1.5},
	Progress:     turbobulk.LogProgress(os.Stdout),
})
switch {
case errors.Is(err, turbobulk.ErrTimeout):   // still running server-side; GetJob later
case errors.Is(err, turbobulk.ErrJobFailed): // job finished in errored/failed state
}

current, _ := client.GetJob(ctx, submitted.JobID)
fmt.Println(current.Status, current.Status.IsTerminal(), current.Duration())
```

`Job` fields: `JobID`, `Name`, `Status` (`JobPending`, `JobScheduled`, `JobRunning`,
`JobCompleted`, `JobErrored`, `JobFailed`; `IsTerminal()` / `IsFailure()`), `Created`,
`Started`, `Completed`, `User`, `Data`, `Error` (the server's exception text),
`DurationSeconds`, `StatusURL`, `DownloadURL`, `DryRun`, `Raw`.

Polling backs off from a fraction of the interval to a cap, so short jobs return promptly
and long jobs do not generate thousands of requests. Transient poll failures are tolerated
for `WithPollFailureGrace`; `401`/`403`/`404` stop the wait immediately.

### Progress

Every operation accepts a `Progress` callback (or inherits `WithProgress`):

```go
Progress: func(p turbobulk.Progress) {
	switch p.Event {
	case turbobulk.EventSubmitted:
		log.Printf("job %s submitted for %s", p.JobID, p.Model)
	case turbobulk.EventStatusChange:
		log.Printf("[%s] %s", p.Elapsed.Round(time.Second), p.Status)
	case turbobulk.EventCompleted:
		log.Printf("%s", p.Message) // "Completed: 1,200 rows inserted in 3.2s"
	case turbobulk.EventCacheHit, turbobulk.EventCacheMiss, turbobulk.EventCacheCurrent, turbobulk.EventCacheStatus:
	case turbobulk.EventExportReady, turbobulk.EventDownloading, turbobulk.EventRedirect, turbobulk.EventSaved:
		log.Printf("%s %s", p.Event, p.Path+p.URL)
	}
}
```

`turbobulk.LogProgress(w)` prints each update's `Message` to a writer.

## Errors

Every error wraps a sentinel and most carry a typed struct, so both styles work:

```go
job, err := client.Load(ctx, req)

var jobErr *turbobulk.JobFailedError
var apiErr *turbobulk.APIError
var authErr *turbobulk.AuthenticationError
switch {
case errors.As(err, &jobErr):
	issue := jobErr.Issue() // *Issue: ErrorType, Message, Constraint, Column, Value, ReferencedTable, Suggestion
	log.Printf("job %s failed: %s (%s)", jobErr.Job.JobID, issue.Message, issue.Suggestion)
case errors.Is(err, turbobulk.ErrWritesDisabled):
	// enable_writes: False on the server; exports still work
case errors.Is(err, turbobulk.ErrPermissionDenied):
	// read-only token, or missing dcim.add_device etc.
case errors.As(err, &authErr):
	log.Println(authErr.Detail, authErr.Hint) // Hint explains Bearer vs Token for v1/v2 tokens
case errors.As(err, &apiErr):
	log.Printf("HTTP %d %s: %s", apiErr.StatusCode, apiErr.ErrorType, apiErr.Message)
case errors.Is(err, turbobulk.ErrTimeout):
case errors.Is(err, turbobulk.ErrConnection):
}
```

| Type | Sentinel | When |
|---|---|---|
| `*AuthenticationError` (`StatusCode`, `Detail`, `Hint`) | `ErrAuthentication` | `401`, or a `403` that is really an invalid token |
| `*PermissionDeniedError` (`StatusCode`, `Detail`) | `ErrPermissionDenied` | Missing model permission, read-only token |
| `*APIError` (`StatusCode`, `Method`, `URL`, `ErrorType`, `Message`, `Fields`, `Body`, `Attempts`) | `ErrWritesDisabled` when `ErrorType == "writes_disabled"` | Any other non-2xx; `ErrorType` is the server's `error_type` |
| `*JobFailedError` (`Job`; `Issue()`, `ErrorType()`) | `ErrJobFailed` | The job ran and finished `errored`/`failed` |
| `*ValidationError` (`Model`, `Errors`, `Warnings`) | `ErrValidation` | `DryRunResult.Err()` when the data is invalid |
| `*ConnectionError` (`Method`, `URL`, `Err`, `Attempts`) | `ErrConnection`; wraps `context.DeadlineExceeded` on timeouts | Transport failure after retries |
| `*Error` | `ErrTurboBulk`, `ErrTimeout` | Configuration mistakes, waits that exceeded `Timeout` |

Server `error_type` values are available as constants: `ErrorTypeModelNotFound`,
`ErrorTypeModelExportOnly`, `ErrorTypeModelWriteDenied`, `ErrorTypeInvalidFilter`,
`ErrorTypeFileUpload`, `ErrorTypeFileSizeExceeded`, `ErrorTypeForeignKey`,
`ErrorTypeUnique`, `ErrorTypeNotNull`, `ErrorTypeCheck`, `ErrorTypeExclusion`,
`ErrorTypeDataType`, `ErrorTypeStringTooLong`, `ErrorTypePreValidation`,
`ErrorTypePermissionDenied`, `ErrorTypeUnknown`, `ErrorTypeWritesDisabled`.

`ErrTurboBulk` matches every error the package returns.

## Data file helpers

### JSONL

```go
// Whole slice in one call; gzip when the name ends in .gz.
err := turbobulk.WriteJSONL("sites.jsonl.gz", rows)
rows, err := turbobulk.ReadJSONL[site]("export.jsonl.gz")

// Streaming
w, err := turbobulk.CreateJSONL("devices.jsonl.gz")
for _, d := range devices {
	if err := w.Encode(d); err != nil { ... }
}
err = w.Close()
fmt.Println(w.Rows())

r, err := turbobulk.OpenJSONL(export.Path) // gzip detected from the bytes
defer r.Close()
for {
	var row map[string]any
	if err := r.Decode(&row); err == io.EOF {
		break
	} else if err != nil { ... }
}
```

`NewJSONLWriter(io.Writer)` and `NewJSONLReader(io.Reader)` work on any stream. HTML
escaping is disabled so values pass through verbatim; `Decode` into `interface{}` targets
uses `json.Number` so large IDs keep their precision.

### Parquet

The `parquet` module wraps [parquet-go](https://github.com/parquet-go/parquet-go):

```go
import "github.com/netboxlabs/netbox-turbobulk-go/parquet"

type site struct {
	Name   string   `parquet:"name"`
	Slug   string   `parquet:"slug"`
	Status string   `parquet:"status"`
	Tags   []string `parquet:"_tags,list"`          // lists need the list tag
	Region *int64   `parquet:"region_id,optional"`  // nullable columns need optional
	CF     string   `parquet:"custom_field_data"`   // JSON encoded as a string
}

err := parquet.WriteFile("sites.parquet", rows, parquet.WithCompression(parquet.Zstd()))
rows, err := parquet.ReadFile[site]("export.parquet")

w, err := parquet.Create[site]("big.parquet", parquet.WithRowGroupRows(100_000))
err = w.Write(rows...)
err = w.Close()

r, err := parquet.Open[site]("export.parquet")
buf := make([]site, 1024)
n, err := r.Read(buf)
```

Column names must match the model's TurboBulk schema exactly (`ModelSchema` tells you).
Pass `Format: turbobulk.FormatParquet` on an `ExportRequest` to receive Parquet; loads
detect it from the file.

## NetBox REST helpers

Bulk loads need primary keys for every foreign key, and often a few reference objects.
The REST helpers use the client's authentication, retries, timeouts and error classification:

```go
type ref struct {
	ID   int    `json:"id"`
	Slug string `json:"slug"`
}

// One page
var page struct{ Count int `json:"count"` }
err := client.RESTGet(ctx, "/api/dcim/sites/", url.Values{"slug": {"ams1"}, "brief": {"1"}}, &page)

// Every page, decoded
sites, err := turbobulk.RESTList[ref](ctx, client, "/api/dcim/sites/", url.Values{"region": {"emea"}})

// Every page, raw
raw, err := client.RESTGetAll(ctx, "/api/dcim/manufacturers/", nil)

// Create and delete reference objects
var created ref
err = client.RESTPost(ctx, "/api/extras/tags/", map[string]any{"name": "imported", "slug": "imported"}, &created)
err = client.RESTDelete(ctx, "/api/dcim/sites/", []map[string]int{{"id": 1}, {"id": 2}})

// Object type ids (for cable terminations, custom field object types, ...)
ifaceType, err := client.ObjectTypeID(ctx, "dcim", "interface")
```

For anything else, `NewRequest`, `Do` and `CheckResponse` build authenticated requests
against any NetBox URL and classify error responses the same way the rest of the client does.

## Environment variables

| Variable | Description |
|---|---|
| `NETBOX_URL` | NetBox base URL, used when `WithBaseURL` is not given |
| `NETBOX_TOKEN` | API token, used when `WithToken` is not given |

## Branching

Load, delete and export accept `Branch: "name"` to operate inside a netbox-branching
branch. See the [Branching guide](branching.md).

## Concurrency

A `*Client` is safe for concurrent use. Share one per NetBox instance; it pools connections.
