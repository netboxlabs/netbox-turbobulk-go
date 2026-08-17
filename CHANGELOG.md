# Changelog

All notable changes to the TurboBulk Client will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Named interface types for the options valid on more than one call: `WriteOption` (Load, Validate, Delete), `JobOption` (adds Export, CheckExportCache), `PollOption` (adds WaitForJob), and `ProgressOption` (adds New). The nine constructors that returned an anonymous interface literal now return one of these. Callers are unaffected — a named interface and an anonymous one with the same method set have identical underlying types, so code that wrote the literal out in a variable, slice, or wrapper signature still compiles — but the signatures are now readable in godoc and referable by name. The per-call compile-time restriction is unchanged: passing an `ExportOption` to `Delete` is still a compile error.
- Defined types with typed constants for the parameters that have a fixed set of legal values: `Mode` (`ModeInsert`, `ModeUpsert`), `ValidationMode` (`ValidationModeNone`, `ValidationModeAuto`, `ValidationModeFull`), `Format` (`FormatJSONL`, `FormatParquet`), and `Status` (`StatusPending`, `StatusRunning`, `StatusCompleted`, `StatusErrored`, `StatusFailed`). The legal values are now discoverable from the type and on pkg.go.dev instead of only from a doc comment.
- `Status.IsTerminal` and `Status.IsFailure`, so callers stop comparing status strings. An unrecognized status is deliberately non-terminal: `Status` is received rather than sent, so a value a later server version introduces decodes unchanged and is treated as still running rather than matching a failure branch.

### Changed

- Testing only: deterministic timing tests using `testing/synctest`, covering the default one-second poll interval and one-hour poll timeout — neither of which a wall-clock test can wait for — plus exactly when a poll timeout fires and how it races a context deadline. The file is gated behind `//go:build go1.25`; the module's `go` directive stays at 1.24 and consumers are unaffected, since a test file is not part of the package they build. Every eligible test in both modules now calls `t.Parallel()`, and CI runs with `-shuffle=on`.
- Internal only: the export request payload is built from a typed struct instead of a `map[string]any`, and `dry_run` from a typed field instead of being parsed back out of the form it was just written into. No value the package writes is asserted back out of an `any` any more, so a mistyped key can no longer compile into a silent zero value. The JSON sent is unchanged — verified field by field against the previous implementation across six option combinations — except that object members now appear in the struct's field order rather than alphabetically, which JSON leaves unordered and the server parses into a dict.
- An export download whose URL redirects within the NetBox host now keeps the credential instead of dropping it. Previously any redirect at all was assumed to lead to cloud storage, so a NetBox-internal 3xx — a reverse proxy normalising a path, say — produced an unauthenticated follow-up request and a 403. A relative `Location` is also resolved against the URL that issued it, per [RFC 3986 §5.3](https://www.rfc-editor.org/rfc/rfc3986#section-5.3); it previously failed outright with `unsupported protocol scheme ""`.
- `Client` implements `fmt.Stringer`, redacting `Token`. Printing a client with `%v`, `%+v`, `%s`, `fmt.Print`, or as a field of a larger logged struct previously wrote the API token verbatim; it now reports whether a token is set and which format it appears to be. `%#v` still shows the fields — it ignores `Stringer` — and remains a deliberate debugging escape hatch, as it is for `net/url.URL`. This changes the output of anything currently formatting a `*Client`.
- `Client`'s documented concurrency guarantee now states its condition: safe for concurrent use **provided the fields are not modified after `New` returns**. `BaseURL` and `Token` are read on every request with no synchronisation, so writing to either during an in-flight call is a data race. Nothing changed in the code — the guarantee was already only true under that condition, and it is now written down and covered by a `-race` test.
- `ErrTurboBulk`'s message is `"turbobulk: client error"` rather than the bare `"turbobulk"`, matching the `"pkg: description"` form every standard-library sentinel uses. Nothing observable changes: the sentinel is reported by `Unwrap` and is never embedded in an error string, so it only showed up when printing the sentinel itself. The name was deliberately left as `ErrTurboBulk` despite repeating the package — the reasoning is recorded on the declaration.
- Error strings are now lowercase, unpunctuated, and single-line, per [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments#error-strings). `AuthError` reads `turbobulk: 401 authentication failed` rather than `... 401 Authentication failed`, and its v2-token hint is appended in parentheses on the same line instead of after a blank line — the hint is still available on its own as `AuthError.Hint`. The job-failure fallback is `unknown error` rather than `Unknown error`. Text this package did not write — a response body, the server's `detail`, a job's error message, a wrapped error's own string — has its whitespace collapsed before it reaches an error string, so an HTML error page or a Python traceback can no longer split one error across several log lines. Only the rendered message is normalized: `errors.Is` and `errors.As` traverse `Unwrap`, and `HTTPError.Body` still holds the verbatim bytes. Code matching on the old capitalization needs updating; matching on error text was always fragile and the typed errors are the supported way to branch.
- `WithMode`, `WithValidationMode`, and `WithFormat` take their defined type instead of `string`; `JobResult.Status` and `Progress.Status` are `Status` instead of `string`. Existing call sites that pass or compare a string *literal* keep compiling, because Go converts an untyped string constant implicitly. Code that passes a `string` **variable**, or assigns `JobResult.Status` to one, needs an explicit conversion.
- An unknown `Mode`, `ValidationMode`, or `Format` is rejected with a `*ValidationError` before the request is sent, naming the option and listing the legal values. A defined type alone does not catch this — `WithFormat("PARQUET")` compiles, since untyped string constants convert implicitly — so previously a misspelled format produced a local filename with the wrong suffix and a confusing server-side error.
- `ValidationError` gained an `Err` field carrying the underlying cause, and its `Unwrap` now returns `[]error` (`ErrTurboBulk` plus that cause) to match `ConnectionError`. `errors.Is` and `errors.As` are unaffected; only code calling `(*ValidationError).Unwrap()` directly would need to change.
- The error for an unopenable data file no longer says "data file not found". It reports what was attempted and lets the wrapped `*fs.PathError` supply the path and the reason, so the text is accurate when the file exists but cannot be read.

### Fixed

- `WithPollTimeout` now ends the poll when it expires, not at the next poll. The deadline was checked before each poll, so expiry was noticed up to a full poll interval late, after a request the caller had no budget left for — `WithPollTimeout(10*time.Minute)` with `WithPollInterval(5*time.Minute)` gave up at fifteen. The timeout is now a deadline on the context the status requests use, so it applies to the waits between polls as well as to each request. The error is unchanged: a `*ConnectionError` wrapping `context.DeadlineExceeded`.
- Caller-supplied identifiers are now escaped before being placed in a request path. A `jobID` or model name containing `/`, `?`, or `#` used to change the request target: `JobStatus(ctx, "../../../api/dcim/sites")` addressed a path outside the plugin's namespace, and `ModelSchema(ctx, "dcim.site?x=1")` injected a query string. Affected `JobStatus`, `ModelSchema`, and the export download URL. `RESTGet`'s `endpoint` is deliberately still used as given — it is a path, not a single segment, so escaping it would turn its separators into `%2F`; its doc comment now says so and points at `params` for caller-supplied values.
- Errors that originate in another package are now reachable with `errors.Is` and `errors.As` instead of being formatted into a message and dropped. A data file that cannot be opened carries the `*fs.PathError` from `os.Open`, so `errors.Is(err, fs.ErrNotExist)` distinguishes a missing file from an unreadable one — previously both reported "data file not found" and neither matched `fs.ErrNotExist`. The same applies to the JSON encode/decode failures in `postJSON`, `decodeJSON`, and `post_hooks` encoding, whose `*json.SyntaxError` and friends are now reachable.

### Security

- The NetBox API token is no longer sent to third-party cloud-storage hosts during an export download. The client stripped the credential only when it reached storage by *following a redirect*, but NetBox can also return the presigned URL directly in `download_url` or `data.file_url`, with no 3xx involved. On that path the token was attached to a request to the storage provider (S3, GCS, Azure — a host the caller did not configure and may not control), and the provider's 403s were additionally misreported as `*AuthError`. The credential decision is now made per request from the host the URL names, so it holds however the URL was arrived at. A URL that fails to parse is treated as third-party and withheld from, because an omitted token yields a readable 403 while a leaked one cannot be recalled.

## [0.1.13] - 2026-08-05

### Changed

- **Rewritten in Go.** The client is now a Go library, `github.com/netboxlabs/netbox-turbobulk-go`, replacing the Python `turbobulk-client` package. The server API is unchanged.
- The API surface is idiomatic Go: functional options with compile-time restriction of which options apply to which call (e.g. `WithFilters` only compiles on `Export`), `context.Context` on every call, typed response structs with a `Raw` escape hatch for fields not yet modeled, and an `errors.Is`/`errors.As` hierarchy in place of exception classes.
- `verbose=True` is replaced by a progress callback, `WithProgress`. `turbobulk.LogProgress(os.Stdout)` reproduces the Python client's printed output.
- Parquet support moved to the examples module (`examples/internal/parquetutil`), so the library itself has zero dependencies beyond the Go standard library.
- `WithPostHooks` now applies to `Delete` as well as `Load`; the server always accepted `post_hooks` on both endpoints, but the Python client only exposed it on `load()`.

### Added

- `WaitForJob` is now public. The Python client had it only as the private `_wait_for_job`.
- `WithPollFailureGrace` — job polling now rides out transient status-read failures (transport errors, 429, 5xx, and the 404 a freshly submitted job can briefly return) for up to thirty seconds of consecutive failures by default, instead of abandoning the job on the first one. Failures a retry cannot fix — authentication, an unparseable response, a canceled context — still end the poll immediately. Applies to `Load`, `Delete`, `Export`, and `WaitForJob`.

### Fixed

- A server that accepts the connection and never responds can no longer hang a call forever. The default HTTP client now waits at most five minutes for response headers. It sets no overall timeout, so long export downloads and large uploads are not cut off. The poll timeout now also bounds each status read, so it ends the wait even while a read is still waiting on the server.
- `WithInsecureSkipVerify` combined with a `WithHTTPClient` client whose transport is not an `*http.Transport` (an otelhttp wrapper, for example) now makes `New` return an error. Before, the client's transport was silently replaced, and its tracing, proxy, or retry behavior was lost. `New` also no longer panics when the program has replaced `http.DefaultTransport`, as `httpmock.Activate` does.
- A failed export download from the storage provider's presigned URL, such as a 403 for an expired URL, is now an `*HTTPError` that carries the provider's response body. Before, it was reported as an `*AuthError`, with advice to reformat the NetBox token when the token was not v2, and the provider's error code was lost.
- `Progress.Result` is now set only on the terminal event, as documented. Before, every status-change event carried the job's current snapshot, so a callback that treated a non-nil `Result` as final acted on a running job.
- `RESTGetAll` now returns every row or an error, never a partial result with a nil error. It fails with a `*ValidationError` when pagination cannot continue (the server's `next` URL cycles back to an offset already served, has no offset, or does not parse) or a page is malformed (no `results` array, or a result that is not a JSON object). The Python client silently returned the rows collected so far, or polled a repeated offset forever.
- `WithPollInterval` and `WithPollTimeout` now reject a zero or negative duration. The call fails with a `*ValidationError` before it sends any request, so no job is submitted and then left unpolled. Before, a non-positive interval panicked inside the library, and a non-positive timeout ended the poll before the first status read. `WithNoWait` calls do not poll, so they are not checked.
- `ContentTypeID` now checks the response before it trusts it. It fails with a `*ValidationError` unless there is exactly one result and its `app_label` and `model` match the request. Before, it returned the first row's id. If NetBox ignored a renamed filter, that id was some other model's (for example `admin.logentry`), and it was bulk-written into cables' `termination_type_id`.
- A `limit` passed to `RESTGetAll` now sets the page size instead of being silently replaced with 1000. It still does not cap the result set: every page is fetched.
- The job-failure message now has a three-tier fallback (`data.error.message`, then top-level `error`, then `"Unknown error"`) where the Python client had only one field to fall back to, producing a bare `None` in some failure shapes.
- Example 06's teardown no longer passes an export result object where a file path was expected; the equivalent Python example crashed on every invocation of that step.
- Example 10's validation-error demo no longer dies on an unguarded exception when the server returns a pre-validation rejection.
- Example 11 no longer calls `wait_for_job` and `delete_by_filter`, neither of which existed on the Python client. The Go port uses the public `WaitForJob` and implements cleanup with the export-then-delete-by-ID pattern; there is no delete-by-filter endpoint.

## [0.1.3] - 2026-03-25

### Changed

- **Write APIs disabled by default**: The server `enable_writes` setting now defaults to `False`. Write operations (load, delete) require explicit `enable_writes: True` in plugin config. Export and read endpoints are unaffected.

## [0.1.2] - 2026-03-18

### Added

- **Server: `?stream=true` parameter**: Download endpoints now accept `?stream=true` to bypass presigned URL redirects and stream the file through Django. This is useful for browser-based API clients (e.g. Visual Explorer) where `fetch()` would hit CORS errors following cross-origin redirects to cloud storage. The Python client does not need this parameter — it handles redirects natively.

## [0.1.1] - 2026-03-18

### Fixed

- **Cloud storage downloads**: When NetBox uses cloud storage (S3, GCS, Azure), export downloads now work correctly via HTTP 302 redirects to presigned URLs. Previously, clients received a JSON wrapper `{"download_url": "..."}` instead of the actual file, causing silent data corruption.
- **Streaming downloads**: Downloads now stream to disk via `iter_content()` instead of loading the entire file into memory, reducing memory usage for large exports.
- **Presigned URL auth**: Redirect-followed requests to presigned URLs no longer include the NetBox authorization header, which caused 403 errors on some cloud providers.

### Changed

- `_download_export_file()` now uses `allow_redirects=False` and follows redirects manually to strip auth headers for presigned URLs.
- Minimum compatible server version: 0.1.1 (server must return 302 redirects for cloud storage).

## [0.1.0] - 2025-02-04

### Added

Initial public release of the TurboBulk Python client library.

**Core Features:**
- `TurboBulkClient` class for interacting with TurboBulk API
- `load()` method for bulk insert and upsert operations
- `delete()` method for bulk delete operations
- `export()` method for bulk data exports
- `validate()` method for validating data without committing

**Data Format Support:**
- JSONL (JSON Lines) as the default format - easy to create in any language
- Parquet support for maximum throughput with large datasets
- Automatic format detection from file extension or content

**Validation:**
- `validation_mode` parameter: `none`, `auto` (default), `full`
- `validate()` convenience method for testing data before load

**Export Caching:**
- Automatic caching of export results when data is unchanged
- `force_refresh` parameter to bypass cache
- `check_cache_only` mode for efficient sync workflows
- Client-side cache key validation with HTTP 304 support

**Helper Methods:**
- `get_models()` - List available models with schemas
- `get_template()` - Generate template dict with required fields for a model

**Error Handling:**
- `TurboBulkError` base exception
- `JobFailedError` with job result details
- `ValidationError` for data validation failures
- `ConnectionError` for network issues
- `AuthenticationError` for token problems

**Configuration:**
- Environment variable support (`NETBOX_URL`, `NETBOX_TOKEN`)
- SSL verification toggle
- Verbose mode for debugging

### Documentation

- Comprehensive README with quick start guide
- Full API reference documentation
- User guide with operational runbooks
- 12 progressive example scripts
- Troubleshooting guide

### Examples

- `01_hello_turbobulk.py` - Basic site insert
- `02_device_inventory.py` - Devices with FK resolution
- `03_export_transform.py` - ETL workflow
- `04_interface_bulk.py` - Bulk interface creation
- `05_cable_connections.py` - Cable terminations
- `06_gpu_datacenter_cabling.py` - Large-scale cabling (200K cables)
- `07_post_hooks.py` - Post-operation hooks
- `08_branching_workflow.py` - NetBox Branching integration
- `09_cached_exports.py` - Export caching strategies
- `10_validation_best_practices.py` - Validation patterns
- `11_event_streams.py` - Server-sent events for job progress
- `12_format_comparison.py` - JSONL vs Parquet performance
