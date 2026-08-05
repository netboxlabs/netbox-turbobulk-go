# TurboBulk Client: Python → Go Port

**Date:** 2026-08-05
**Source:** `netbox-turbobulk-public` (Python, ~9,400 lines)
**Target:** `netbox-turbobulk-go`, module `github.com/netboxlabs/turbobulk`

## Goal

Port the TurboBulk NetBox client library from Python to Go: library code, tests,
documentation, and examples. The Go client talks to the same unchanged TurboBulk
server API, so the wire protocol is fixed and the port is constrained to it.

## Scope

In scope:

- `src/turbobulk_client/` → root Go package (`client.py`, `exceptions.py`, `__init__.py`)
- `tests/test_client.py` → Go tests
- `docs/` — 7 markdown files, updated for Go
- `examples/` — 12 numbered programs, `verify.py`, `run_all_examples.py`, and the
  `common/` helper package, all converted to Go
- `README.md`, `CHANGELOG.md`, `SECURITY.md`, `.gitignore`, CI workflow
- `LICENSE` — copied byte-for-byte, no changes

Out of scope:

- `scripts/check_version_consistency.py` and its test. It compares
  `pyproject.toml` against `__init__.py`; Go has no equivalent pair of version
  declarations. Dropped by decision, not oversight.
- `.idea/`, `uv.lock`, `src/turbobulk_client.egg-info/` — IDE and packaging
  artifacts with no Go counterpart.
- Any change to the TurboBulk server or its API.

## Decisions

Four decisions were settled during design; each closed off alternatives that
would otherwise look reasonable mid-implementation.

**Idiomatic Go, not a literal transliteration.** Functional options for the many
optional parameters, `context.Context` on every network call, typed response
structs, and `errors.Is`/`errors.As` for the error hierarchy. Rejected: an
options struct per method mirroring the Python keyword arguments 1:1, and
map-based responses. Callers get compile-time safety; the mapping back to the
Python names stays obvious.

**Parquet is an examples-only dependency.** The client core never touches
Parquet — the server auto-detects format from the uploaded file — so the root
module stays stdlib-only. This mirrors Python's `pip install
turbobulk-client[parquet]` optional extra.

**Two Go modules.** Root module `github.com/netboxlabs/turbobulk` is
zero-dependency. `examples/` is a separate module requiring `parquet-go` with a
`replace` directive back to the parent, so `parquet-go` never enters a library
consumer's module graph. Cost: two `go test` invocations, two CI steps.

**Example 11's broken calls get fixed, not faithfully reproduced.**
`examples/11_event_streams.py` calls `client.wait_for_job()` and
`client.delete_by_filter()`. Neither exists on `TurboBulkClient`; both raise
`AttributeError` at runtime in Python today. There is also no delete-by-filter
endpoint anywhere in `docs/api-reference.md`. In Go these would be compile
errors, breaking `go build ./...`. Resolution: export `WaitForJob` on the client
(it is a genuinely useful public method — the existing private `_wait_for_job`),
and rewrite example 11's cleanup to export matching sites and delete them by ID,
the pattern examples 01–10 and 12 already use. Report the divergence so the
Python repo can be fixed independently.

## Repository layout

```
/                              module github.com/netboxlabs/turbobulk  (zero deps)
  LICENSE                      copied verbatim
  README.md  CHANGELOG.md  SECURITY.md  .gitignore
  go.mod
  turbobulk.go                 package doc + Version const
  client.go                    Client, New, all API methods
  options.go                   ClientOption + per-call option types
  types.go                     response structs
  errors.go                    error types
  client_test.go  options_test.go  errors_test.go
  template_test.go  download_test.go  export_test.go
  docs/                        7 files, ported
  examples/                    module github.com/netboxlabs/turbobulk/examples
    go.mod                     requires parquet-go; replace => ../
    README.md
    internal/jsonlutil/        create/read/count/stream JSONL(.gz)
    internal/parquetutil/      create/read/count/merge Parquet + NetBox schemas
    internal/topology/         GPU datacenter spine-leaf generator
    internal/runner/           shared flag parsing, client bootstrap, output
    01-hello-turbobulk/main.go
    02-device-inventory/main.go
    03-export-transform/main.go
    04-interface-bulk/main.go
    05-cable-connections/main.go
    06-gpu-datacenter-cabling/main.go
    07-post-hooks/main.go
    08-branching-workflow/main.go
    09-cached-exports/main.go
    10-validation-best-practices/main.go
    11-event-streams/main.go
    12-format-comparison/main.go
    verify/main.go
    run-all/main.go
  .github/workflows/ci.yml
```

Each example needs its own directory because each is a `main` package. Directory
names use hyphens per Go convention, replacing the Python underscores.

## Client API

```go
func New(opts ...ClientOption) (*Client, error)
```

Client options: `WithBaseURL(string)`, `WithToken(string)`,
`WithHTTPClient(*http.Client)`, `WithInsecureSkipVerify()`,
`WithProgress(func(Progress))`.

Base URL and token still fall back to `NETBOX_URL` and `NETBOX_TOKEN` when not
passed. A missing value for either is an error at construction, as in Python.
Trailing slashes are stripped from the base URL. Token version is auto-detected:
a `nbt_` prefix selects `Authorization: Bearer <token>`, anything else selects
`Authorization: Token <token>`.

Methods, all taking `ctx context.Context` first:

```go
func (c *Client) Models(ctx) ([]ModelInfo, error)
func (c *Client) ModelSchema(ctx, model string) (*ModelSchema, error)
func (c *Client) Template(ctx, model string, opts ...TemplateOption) (map[string]any, error)
func (c *Client) Load(ctx, model, dataPath string, opts ...LoadOption) (*JobResult, error)
func (c *Client) Validate(ctx, model, dataPath string, opts ...LoadOption) (*JobResult, error)
func (c *Client) Delete(ctx, model, dataPath string, opts ...DeleteOption) (*JobResult, error)
func (c *Client) Export(ctx, model string, opts ...ExportOption) (*ExportResult, error)
func (c *Client) CheckExportCache(ctx, model string, opts ...ExportOption) (*ExportResult, error)
func (c *Client) JobStatus(ctx, jobID string) (*JobResult, error)
func (c *Client) WaitForJob(ctx, jobID string, opts ...WaitOption) (*JobResult, error)
func (c *Client) RESTGet(ctx, endpoint string, params url.Values) (map[string]any, error)
func (c *Client) RESTGetAll(ctx, endpoint string, params url.Values) ([]map[string]any, error)
func (c *Client) ContentTypeID(ctx, appLabel, model string) (int, error)
```

Go naming drops the `get_` prefix (`get_models` → `Models`,
`get_content_type_id` → `ContentTypeID`). `Validate` remains a thin wrapper over
`Load` with dry-run forced on, as in Python. `CheckExportCache` remains a thin
wrapper over `Export`.

### Method name mapping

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

### Deliberate divergences

**`verbose bool` → progress callback.** A library should not print to stdout.
`WithProgress(func(Progress))` replaces it. `turbobulk.LogProgress(w io.Writer)`
returns a callback reproducing Python's exact output lines, which the examples
use so their terminal output matches the Python originals. The default is
silent.

```go
type Progress struct {
    Operation string        // "insert dcim.site", "dry-run delete dcim.device"
    JobID     string
    Status    string        // "pending", "running", "completed"
    Elapsed   time.Duration
    Result    *JobResult    // set on the terminal event only
}
```

**`wait bool` → `WithNoWait()`.** Waiting stays the default, matching Python;
opting out is explicit and reads better than `WithWait(false)`.

**Tri-state parameters become presence-based options.** `dispatch_events` and
`apply_save_hooks` are nil/true/false in Python, where nil means "use the server
default" and is materially different from false. In Go,
`WithDispatchEvents(bool)` and `WithApplySaveHooks(bool)` set the value; omitting
the option omits the form field entirely. No `*bool` in the caller's face, and
the three-way distinction survives.

**`timeout: int = 3600` → `WithPollTimeout(time.Duration)`.** Defaults to one
hour, matching Python. Context cancellation is honored independently — whichever
of the two fires first ends the poll. Keeping the explicit option prevents a
caller passing `context.Background()` from polling forever.

**`poll_interval: float = 1.0` → `WithPollInterval(time.Duration)`.** Same
default of one second.

### Per-call options

`LoadOption`: `WithMode(string)`, `WithConflictFields(...string)`,
`WithConflictConstraint(string)`, `WithValidationMode(string)`,
`WithPostHooks(map[string]bool)`, `WithCreateChangelogs(bool)`,
`WithDispatchEvents(bool)`, `WithApplySaveHooks(bool)`, `WithBranch(string)`,
`WithDryRun()`, `WithNoWait()`, `WithPollInterval`, `WithPollTimeout`,
`WithProgress`.

`DeleteOption`: `WithKeyFields(...string)`, `WithCascadeNullableFKs(bool)`,
`WithCreateChangelogs(bool)`, `WithDispatchEvents(bool)`, `WithBranch(string)`,
`WithDryRun()`, `WithNoWait()`, plus the poll and progress options.

`ExportOption`: `WithFilters(map[string]any)`, `WithFields(...string)`,
`WithIncludeCustomFields(bool)`, `WithIncludeTags(bool)`, `WithFormat(string)`,
`WithOutputPath(string)`, `WithForceRefresh()`, `WithCheckCacheOnly()`,
`WithClientCacheKey(string)`, `WithBranch(string)`, `WithNoWait()`, plus the poll
and progress options.

`TemplateOption`: `WithOptionalFields()`.

`WaitOption`: `WithPollInterval`, `WithPollTimeout`, `WithProgress`,
`WithOperationLabel(string)`.

Many options apply to more than one call type, and duplicating each across
`LoadOption`, `DeleteOption`, and `ExportOption` would mean three
implementations of `WithBranch`. Instead there is one internal request struct
holding every field any call can set:

```go
type request struct {
    form         url.Values   // repeated keys preserved
    json         map[string]any
    pollInterval time.Duration
    pollTimeout  time.Duration
    progress     func(Progress)
    wait         bool
    outputPath   string
}
```

The option types are interfaces with a single unexported method:

```go
type LoadOption   interface{ applyLoad(*request) }
type DeleteOption interface{ applyDelete(*request) }
type ExportOption interface{ applyExport(*request) }
```

A shared option is one concrete type implementing whichever of those it is valid
for. `WithBranch` returns a value implementing all three; `WithMode` returns one
implementing only `applyLoad`. So each option is written once, and the compiler
rejects an option passed to a call it does not apply to — `WithMode` cannot be
handed to `Delete`.

## Types

```go
type JobResult struct {
    JobID, Name, Status, User, Error, StatusURL, Message string
    Created, Started, Completed *time.Time
    DurationSeconds *float64
    DryRun bool
    Data *JobData
    Raw map[string]json.RawMessage
}

type JobData struct {
    Model, Mode string
    RowsProcessed, RowsInserted, RowsUpdated, RowsDeleted, RowsAffected int
    TagsProcessed int
    DryRun, Valid, Success bool
    Rows, FKsWouldNullify int
    Errors, Warnings []any
    PostHooks map[string]PostHookResult
    EventDispatchJobID string
    FileURL, FilePath string
    Error *JobError
    Raw map[string]json.RawMessage
}

type JobError struct {
    ErrorType, Message, Column, Value, ReferencedTable, Suggestion string
}

type PostHookResult struct {
    Success bool
    RowsUpdated int
}

type ExportResult struct {
    JobResult
    Cached bool
    StatusCode int
    CacheKey string
    CacheCreatedAt *time.Time
    DownloadURL string
    FileSizeBytes int64
    RowCount int
    DataChanged bool
    Path string
}

type ModelInfo struct {
    AppLabel, ModelName, Label string
    Raw map[string]json.RawMessage
}

type ModelSchema struct {
    AppLabel, ModelName, Table string
    Fields []SchemaField
    Raw map[string]json.RawMessage
}

type SchemaField struct {
    Name, Type string
    PrimaryKey, Nullable bool
    Default any
    ForeignKey string
    Raw map[string]json.RawMessage
}
```

Every struct carries `Raw` holding the complete decoded object, so a server field
not modeled here stays reachable without a library change. This is the
forward-compatibility answer to giving up Python's dicts.

`Errors` and `Warnings` are `[]any` because the server's element shape is not
specified in `docs/api-reference.md` — the only example shows empty arrays, and
the Python examples print elements without inspecting them. Typing them would be
guessing.

`ExportResult` embeds `JobResult` because the export flow returns either a job
result (cache miss, HTTP 202) or a bare cache descriptor (cache hit, HTTP 200)
from the same call, and callers need both shapes from one type. `StatusCode`
distinguishes 200 / 202 / 304, as Python's `result['status_code']` did.

## Errors

```go
var ErrTurboBulk = errors.New("turbobulk")

type AuthError struct{ StatusCode int; Detail, Hint string }
type JobFailedError struct{ Msg string; Result *JobResult }
type ValidationError struct{ Msg string; Errors []any }
type ConnectionError struct{ Op string; Err error }
type HTTPError struct{ StatusCode int; Status string; Body []byte }
```

Each implements `Error() string` and `Unwrap() error` returning `ErrTurboBulk`.
`errors.Is(err, ErrTurboBulk)` therefore catches any of them — the equivalent of
Python's `except TurboBulkError` — while `errors.As` reaches a specific type.
`ConnectionError` additionally exposes the wrapped transport error through a
second unwrap path so `errors.Is(err, context.DeadlineExceeded)` works.

| Python | Go |
|---|---|
| `TurboBulkError` | `ErrTurboBulk` sentinel |
| `AuthenticationError` | `*AuthError` |
| `JobFailedError` | `*JobFailedError` |
| `ValidationError` | `*ValidationError` |
| `ConnectionError` | `*ConnectionError` |
| bare `requests.HTTPError` | `*HTTPError` |

Two behaviors in `_raise_for_status` port unchanged:

- A 401 or 403 whose `detail` contains `write operations are disabled`
  (case-insensitive) is **not** an auth failure. It becomes a plain
  `*HTTPError`, matching Python raising `TurboBulkError` rather than
  `AuthenticationError` there.
- A 401 or 403 where the token lacks the `nbt_` prefix gets the v2-token hint
  appended, pointing at the `nbt_<key>.<plaintext>` format and the repository's
  authentication section. Tokens that do start with `nbt_` get no hint.

## Behaviors that must survive the port

These are the details where a plausible-looking Go rewrite would silently change
what goes over the wire.

- **Repeated form keys.** `conflict_fields` and `key_fields` are sent as one
  form entry per value, never comma-joined. Two Python tests assert this
  specifically; it is a wire-format requirement, not a style preference.
- **Multipart upload.** Load and delete post `multipart/form-data` with the file
  under the `file` key, using the file's base name and content type
  `application/octet-stream`. The body is streamed from disk, not buffered.
- **Booleans as lowercase strings.** Form fields carry `"true"` / `"false"`.
- **Export uses JSON, not form data.** The export endpoint takes an
  `application/json` body while load and delete take multipart.
- **Download redirect handling.** The download request is issued with redirects
  disabled. On a redirect, the `Location` URL is fetched by a bare HTTP client
  carrying **no** `Authorization` header — presigned cloud-storage URLs reject
  requests that do. This is a security-relevant behavior, not an optimization.
- **Streaming to disk.** Downloads copy the response body to the destination
  file in chunks rather than reading it into memory. Python used
  `iter_content(chunk_size=8192)`; Go uses `io.Copy`, which is equivalent and
  chunked.
- **Relative download URLs.** A URL beginning with `/` gets the base URL
  prepended.
- **HTTP 304.** A 304 from export returns a result with `Cached: true` and
  `StatusCode: 304` rather than an error.
- **Export download URL precedence.** Prefer top-level `download_url`, then
  `data.file_url`, then fall back to constructing
  `{api_base}/jobs/{job_id}/download/`.
- **`RESTGetAll` pagination.** Sets `limit=1000` and follows `next` by parsing
  the `offset` query parameter out of it, as Python did.
- **Terminal job statuses.** `completed` succeeds; `errored` and `failed` both
  raise `*JobFailedError` carrying the full result.
- **Template generation rules.** Skip primary keys. Append `_id` to foreign-key
  field names unless already suffixed. Skip nullable fields that have a default
  unless optional fields were requested. Type-based zero values: `Char`/`Text` →
  `""`, `Int`/`BigInt` → `0`, `Bool` → `false`, `JSON` → `map[string]any{}`,
  `Decimal`/`Float` → `0.0`, anything else → `nil`. Substring matching on the
  type name, as in Python.

## Testing

All 34 Python tests port over. Python patched `client.session.post` and
inspected `call_args`; Go uses `httptest.Server`, so the assertions move from
"what did we pass to the HTTP library" to "what actually arrived on the wire" —
real multipart bodies, real repeated form keys, real headers.

That strengthens three tests in particular. The redirect tests currently assert
"we called bare `requests.get`, therefore no auth header." The Go versions
assert the presigned-URL request genuinely arrives with no `Authorization`
header, which is what the test is about.

Ported groups:

| Python test class | Cases | Go coverage |
|---|---|---|
| `TestClientInitialization` | 5 | construction, env fallback, trailing slash, missing URL, missing token |
| `TestGetTemplate` | 5 | table-driven over the field-type rules above |
| `TestValidate` | 2 | dry-run forced on, options forwarded to `Load` |
| `TestLoadDryRun` | 3 | `dry_run` present when set, absent by default, operation label |
| `TestDeleteDryRun` | 2 | `dry_run` present when set, absent by default |
| `TestAuthErrorHandling` | 5 | v2 hint on/off for 401 and 403, writes-disabled carve-out, 500 → `*HTTPError` |
| `TestDownloadHandling` | 6 | 302 redirect, no auth on presigned URL, direct 200, chunked write, error, relative URL |
| `TestLoadListSerialization` | 3 | repeated `conflict_fields` / `key_fields`, `conflict_constraint` |
| `TestLoadApplySaveHooks` | 3 | true, false, and omitted-when-unset |
| **Total** | **34** | — |

Added beyond the Python suite:

- Option application: each option sets exactly the expected field and nothing else.
- Error unwrapping: `errors.Is(err, ErrTurboBulk)` for every error type,
  `errors.As` for each specific type, transport errors reachable through
  `ConnectionError`.
- Export flows: cache hit, cache miss with job, `check_cache_only`, 304, and
  download-URL precedence.
- Context cancellation and poll timeout during `WaitForJob`.
- Round-trip tests for `internal/jsonlutil` (gzipped and plain) and determinism
  and count tests for `internal/topology`. Both are untested in Python.

Tests use no network and no live server, matching Python.

## Examples

Ports, not rewrites: same flags, same output text, same NetBox operations, same
progression from hello-world to a 200K-cable datacenter. Beyond the example-11
fix, the one structural change is that Python's per-file `argparse` boilerplate
moves into `internal/runner`, so each `main.go` is mostly the interesting part.

`internal/runner` provides the `--url` / `--token` / `--prefix` / `--cleanup`
flags common to the set, client construction with `LogProgress(os.Stdout)`
attached, and the section-header formatting the examples print.

`internal/jsonlutil` ports `create_jsonl`, `create_pk_jsonl`, `read_jsonl`,
`jsonl_row_count`, and `create_jsonl_streaming`. The streaming variant takes an
`iter.Seq[map[string]any]` in place of Python's generator.

`internal/parquetutil` ports `create_parquet`, `create_pk_parquet`,
`read_parquet`, `parquet_row_count`, `merge_parquet_files`, and the five
`netbox_schema_*` helpers, on `parquet-go`. Python's column-oriented
`Dict[str, List[Any]]` interface is kept, since the examples are written against
it.

`internal/topology` ports `GPUDatacenterTopology`: the same configurable
dimensions and defaults, the same derived counts, the same deterministic device,
interface, cable, and termination generation, and the same summary output. It
must produce identical names and counts to the Python version for the same
configuration.

`run-all` ports `run_all_examples.py`, invoking each compiled example in order.
`verify` ports `verify.py`, checking connectivity, schema introspection, and
dry-run validation, with the `--test-data` flag for insert/delete.

## Documentation

All 7 files in `docs/` port with Go replacing Python throughout: `index.md`,
`quickstart.md`, `user-guide.md`, `api-reference.md`, `client.md`,
`branching.md`, `troubleshooting.md`.

`api-reference.md` documents the server's HTTP API and is largely
language-neutral. Its `curl` examples stay; its PyArrow schema example becomes
the `parquet-go` equivalent; its response shapes gain references to the Go types
that model them.

`client.md` is the full client reference and is rewritten against the Go API:
every method, option, type, and error, with the naming table above included so
readers coming from the Python client can navigate.

`quickstart.md`, `user-guide.md`, `branching.md`, and `troubleshooting.md` keep
their structure and prose; code blocks become Go, `pip install` becomes `go
get`, and file and method references are updated. `index.md`'s "Python Client"
link becomes "Go Client".

`README.md` is rewritten for Go: `go get github.com/netboxlabs/turbobulk`, Go
code samples, and an examples table pointing at the hyphenated directory names.
The authentication, validation-modes, foreign-key, and when-to-use sections are
language-neutral and carry over intact.

`CHANGELOG.md` carries over with a new entry marking the Go port.
`SECURITY.md` copies as-is — it is language-agnostic policy text.

## CI

`.github/workflows/ci.yml` rewritten for Go, replacing the Python matrix and the
black / isort / mypy lint jobs:

- **test** — `go test ./...` in the root module and in `examples/`, with `-race`.
- **build** — `go build ./...` in both modules, confirming all 14 example
  binaries compile.
- **lint** — `go vet ./...`, `gofmt -l` (failing on any output), and
  `staticcheck`.
- **tidy** — `go mod tidy` in both modules with a check that nothing changed.

The Python `version-consistency` job is dropped along with the script it ran.

## Verification

The port is done when:

1. `go build ./...` succeeds in both modules.
2. `go test ./...` passes in both modules, including `-race`.
3. `go vet ./...` and `gofmt -l .` are clean in both modules.
4. All 30 Python test cases have an identified Go counterpart.
5. Every public Python client method has an identified Go counterpart per the
   mapping table, or an explicit note saying why not.
6. The root module's `go.mod` has no `require` directives beyond the Go version.
7. `LICENSE` is byte-identical to the source — verified by checksum.
8. No file in `docs/`, `README.md`, or the examples references Python except
   where deliberately comparing the two clients.

Live-server verification is out of scope; the examples require a NetBox instance
with TurboBulk enabled, which is not available here. They are verified to
compile and to be faithful ports by review.

## Risks

**Topology generator fidelity.** `topology.py` generates names and cable
pairings with specific integer arithmetic and zero-padded formatting. A
transcription slip produces plausible-looking but different data. Mitigation:
port the arithmetic literally, and test derived counts and a sample of generated
names against values computed from the Python source.

**Parquet type mapping.** PyArrow and `parquet-go` do not have identical type
systems. The five `netbox_schema_*` helpers pin specific types (`pa.int64()`,
`pa.float64()`, `pa.bool_()`, `pa.string()`) that the server reads. Mitigation:
map each explicitly and document the correspondence rather than relying on
`parquet-go`'s inference from Go types.

**Undocumented server response fields.** The typed structs model what
`api-reference.md` documents. A server field used in practice but absent from
the docs would be dropped by a naive port. Mitigation: the `Raw` field on every
struct, populated with the complete decoded object.
