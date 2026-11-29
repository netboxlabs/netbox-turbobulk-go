# netbox-turbobulk-go

The official Go client for [TurboBulk](https://netboxlabs.com/docs/netbox-cloud/turbobulk/),
the high-throughput bulk load, upsert, delete and export API for NetBox Cloud and
NetBox Enterprise. It mirrors the capabilities of the
[Python client](https://github.com/netboxlabs/netbox-turbobulk-public) in idiomatic Go.

- **Zero dependencies.** The client is standard library only and supports Go 1.22+.
  Parquet support lives in an optional nested module.
- **Every server capability.** Insert/upsert by fields or named constraint, dry runs,
  validation modes, post-hooks and save hooks, changelog and event controls,
  netbox-branching, nullable-FK cascading on delete, cache-aware exports with
  conditional (304) requests, Parquet and JSONL.
- **Built for production.** Context-aware everywhere, bounded retries only for
  idempotent calls, separate request/upload/download timeouts, poll back-off with
  transient-failure grace, atomic file writes, credential-safe redirect following,
  typed errors carrying the server's diagnosis, and a `User-Agent` product token.
- **Tested against the real thing.** An end-to-end suite runs every code path against
  NetBox with the TurboBulk plugin, including permission-constrained users and branches.

```go
import turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
```

```bash
go get github.com/netboxlabs/netbox-turbobulk-go
```

## Quick start

```go
client, err := turbobulk.New(
    turbobulk.WithBaseURL("https://netbox.example.com"), // or NETBOX_URL
    turbobulk.WithToken("nbt_..."),                      // or NETBOX_TOKEN
    turbobulk.WithUserAgent("inventory-sync/2.1"),
)
if err != nil {
    return err
}

// 1. Write rows as JSONL (gzip when the name ends in .gz). Column names follow
//    the model's TurboBulk schema: foreign keys are "<field>_id", tags go in "_tags".
type site struct {
    Name   string   `json:"name"`
    Slug   string   `json:"slug"`
    Status string   `json:"status"`
    Tags   []string `json:"_tags,omitempty"`
}
if err := turbobulk.WriteJSONL("sites.jsonl.gz", rows); err != nil {
    return err
}

// 2. Load and wait for the job.
job, err := client.Load(ctx, turbobulk.LoadRequest{
    Model:          "dcim.site",
    DataPath:       "sites.jsonl.gz",
    Mode:           turbobulk.ModeUpsert,
    ConflictFields: []string{"slug"},
    Progress:       turbobulk.LogProgress(os.Stdout),
})
if err != nil {
    return err
}
fmt.Printf("%d inserted, %d updated in %s\n", job.Data.RowsInserted, job.Data.RowsUpdated, job.Duration())

// 3. Export with filters, straight to a file.
result, err := client.Export(ctx, turbobulk.ExportRequest{
    Model:      "dcim.device",
    Filters:    map[string]any{"site__slug": "ams1", "status": "active"},
    Fields:     []string{"id", "name", "serial"},
    OutputPath: "devices.jsonl.gz",
})
```

The [examples](examples/) directory has runnable programs for each workflow.

## Operations

| Operation | Method | Notes |
|---|---|---|
| Discover models | `Models(ctx)` | Includes `WriteDenied` and `ExportOnly` flags |
| Inspect a model | `ModelSchema(ctx, "dcim.site")` | Columns, JSONL types, choices, unique constraints |
| Starter row | `Template(ctx, model, includeOptional)` | Ordered template with example values |
| Load | `Load(ctx, LoadRequest)` | Insert or upsert; waits unless `NoWait` |
| Validate | `Validate(ctx, LoadRequest)` | Dry run; returns `*DryRunResult`, never writes |
| Delete | `Delete(ctx, DeleteRequest)` | By primary key or `KeyFields`; `CascadeNullableFKs` |
| Export | `Export(ctx, ExportRequest)` | Cache-aware; downloads unless `NoDownload` |
| Cache probe | `CheckExportCache(ctx, ExportRequest)` | "Has the data changed?" without a transfer |
| Jobs | `GetJob`, `WaitForJob` | Polling with back-off, timeout and cancellation |
| Downloads | `Download`, `DownloadJob` | Follows storage redirects and envelopes |
| NetBox REST | `RESTGet`, `RESTGetAll`, `RESTList[T]`, `RESTPost`, `RESTDelete`, `ObjectTypeID` | Resolve foreign keys, create reference objects, verify results |

Every request struct is documented in the [package reference](https://pkg.go.dev/github.com/netboxlabs/netbox-turbobulk-go).
Server defaults apply to anything left unset: boolean switches such as
`CreateChangelogs`, `DispatchEvents`, `ApplySaveHooks` and `CascadeNullableFKs`
are `*bool` so "not specified" is distinct from `false`; set them with `turbobulk.Bool(v)`.

### Data files

Loads accept a path (`DataPath`) or any `io.Reader` (`Data` + `Filename`), in JSONL,
gzipped JSONL or Parquet. Files stream to the server; nothing is buffered in memory.
`JSONLWriter`/`JSONLReader` and `WriteJSONL`/`ReadJSONL` cover the JSONL side; the
[`parquet`](parquet/) module covers Parquet. Exports return gzipped JSONL or Parquet,
to `OutputPath` or a temporary file, written atomically via a `.part` sibling.

### Errors

Errors are typed and wrap sentinels, so both styles work:

```go
job, err := client.Load(ctx, req)
var jobErr *turbobulk.JobFailedError
switch {
case errors.As(err, &jobErr):
    // The server's structured diagnosis: constraint, column, value, suggestion.
    issue := jobErr.Issue()
    log.Printf("%s: %s (%s)", issue.ErrorType, issue.Message, issue.Suggestion)
case errors.Is(err, turbobulk.ErrPermissionDenied):
    // Token is read-only or the user lacks the model permission.
case errors.Is(err, turbobulk.ErrWritesDisabled):
    // The server has enable_writes: False.
case errors.Is(err, turbobulk.ErrAuthentication):
    // Bad token; AuthenticationError.Hint explains v1 vs v2 tokens.
case errors.Is(err, turbobulk.ErrTimeout):
    // WaitForJob gave up; the job keeps running server-side.
}
```

| Type | When |
|---|---|
| `*AuthenticationError` | 401, or a 403 that is really an invalid token |
| `*PermissionDeniedError` | Missing model permission, read-only token |
| `*APIError` | Any other non-2xx; `ErrorType` carries the server's `error_type` (`model_not_found`, `invalid_filter`, `file_size_exceeded`, `writes_disabled`, ...) |
| `*JobFailedError` | The job ran and failed; `Issue()` has the parsed database error |
| `*ValidationError` | `DryRunResult.Err()` for an invalid dry run; one `Issue` per offending row |
| `*ConnectionError` | Transport failure after retries; wraps `context.DeadlineExceeded` on timeouts |

### Validation

```go
result, err := client.Validate(ctx, turbobulk.LoadRequest{Model: "ipam.ipaddress", DataPath: path})
for _, issue := range result.Errors {
    fmt.Println(issue) // "row 3: pre_validation: Duplicate IP address 10.0.0.10 in batch"
}
if err := result.Err(); err != nil { ... }
```

`ValidationMode` selects `auto` (model-specific pre-validation rules, the default),
`full` (Django `full_clean()` after the merge, slower, rolls back on failure) or `none`.

### Exports and caching

The server caches export files per request shape. The client surfaces the cache state
and supports conditional requests:

```go
r, _ := client.Export(ctx, req)                       // r.Cached, r.CacheKey, r.CacheVersion
req.ClientCacheKey, req.ClientCacheVersion = r.CacheKey, r.CacheVersion
r2, _ := client.Export(ctx, req)                      // r2.NotModified when still current
probe, _ := client.CheckExportCache(ctx, req)         // probe.Cached / probe.DataChanged, no download
```

Downloads follow 302 redirects to object storage (and the JSON `download_url` envelope
older servers return) **without** forwarding the NetBox token.

### Reliability knobs

```go
turbobulk.New(
    turbobulk.WithRetryOptions(func(p *turbobulk.RetryPolicy) { p.MaxAttempts = 8; p.Backoff = 2 * time.Second }),
    turbobulk.WithRequestTimeout(2 * time.Minute),   // JSON calls and polls
    turbobulk.WithUploadTimeout(time.Hour),          // multipart loads (never retried)
    turbobulk.WithDownloadTimeout(time.Hour),
    turbobulk.WithPollBackoff(turbobulk.PollBackoff{Initial: 500 * time.Millisecond, Max: 10 * time.Second}),
    turbobulk.WithPollFailureGrace(time.Minute),     // tolerate 5xx/429/network blips while polling
    turbobulk.WithLogger(slog.Default()),
)
```

Retries apply only to idempotent calls (GET, export submission, polls) on 429/502/503/504
and transport errors, honour `Retry-After` (capped at `MaxBackoff`), add jitter, and never fire after the request's own
timeout expires. Uploads are sent exactly once.

## Documentation

- [Documentation index](docs/index.md)
- [Quick Start](docs/quickstart.md) — first load in five minutes
- [Client Library](docs/client.md) — configuration, every operation, errors, progress, helpers
- [User Guide](docs/user-guide.md) — when to use TurboBulk, what it bypasses, validation modes, hooks, runbooks
- [Branching](docs/branching.md) — netbox-branching integration
- [Troubleshooting](docs/troubleshooting.md) — errors and resolutions
- [Examples](examples/) and the [end-to-end suite](e2e/README.md)
- [TurboBulk documentation](https://netboxlabs.com/docs/netbox-cloud/turbobulk/) for the server side

## Coming from the Python client

| Python (`turbobulk_client`) | Go |
|---|---|
| `TurboBulkClient(url, token)` | `turbobulk.New(WithBaseURL, WithToken)` |
| `client.load(model, path, mode=, conflict_fields=, ...)` | `client.Load(ctx, LoadRequest{...})` |
| `client.validate(...)` / `dry_run=True` | `client.Validate(ctx, req)` / `LoadRequest{DryRun: true}` |
| `client.delete(model, path, key_fields=)` | `client.Delete(ctx, DeleteRequest{...})` |
| `client.export(model, filters=, output_path=)` | `client.Export(ctx, ExportRequest{...})` |
| `client.get_models()` / `get_model_schema()` / `get_template()` | `Models` / `ModelSchema` / `Template` |
| `client.wait_for_job(job_id)` | `client.WaitForJob(ctx, id, WaitOptions{})` |
| `client.rest_get(...)` | `RESTGet` / `RESTList[T]` |
| `TurboBulkError`, `JobFailedError`, `ValidationError`, ... | Same names; `errors.Is`/`errors.As` |
| `progress_callback=` | `Progress: func(turbobulk.Progress)` or `WithProgress` |
| `write_jsonl(path, rows)` | `turbobulk.WriteJSONL(path, rows)` |

Differences from the Python client are deliberate: request structs instead of keyword arguments, `*bool` for server-defaulted switches, typed errors with `errors.Is`/`errors.As`, and contexts for cancellation and timeouts.

## Repository layout

| Path | Module | Go |
|---|---|---|
| `/` | `github.com/netboxlabs/netbox-turbobulk-go` | 1.22+, no dependencies |
| `parquet/` | `.../netbox-turbobulk-go/parquet` | 1.24+, depends on `parquet-go` |
| `e2e/` | end-to-end suite (`-tags e2e`) | see [e2e/README.md](e2e/README.md) |
| `examples/` | runnable examples | see [examples/README.md](examples/README.md) |

## Requirements

- NetBox Cloud or NetBox Enterprise with the TurboBulk plugin.
- An API token. v2 tokens (`nbt_...`) use `Bearer`; legacy 40-character tokens use
  `Token`; the client picks the right scheme.
- `enable_writes: True` in the plugin configuration for loads and deletes.

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
Licensed under the [Apache License 2.0](LICENSE).
