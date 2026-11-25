# Design notes

This document records the decisions behind the client's shape so that future
changes stay consistent. It complements the package documentation, which
describes *what* each type does.

## Inputs

Three sources informed the design:

1. The **Python client** (`netbox-turbobulk-public`), the reference for
   capabilities: every server parameter it exposes has a Go counterpart.
2. The **NetBox Labs draft** (`port/python-to-go`), a direct port with
   functional options per call (`WithMode(...)`, `WithDryRun(...)`).
3. The **CoreWeave client**, written by the first customer: request structs,
   typed errors, redirect-aware downloads, an e2e suite against a test double,
   and the ask for a recognisable `User-Agent`.

The official client keeps the request-struct style and typed errors from (3),
the full parameter coverage of (1) and (2), and replaces the test double with a
suite that runs against the real plugin.

## Decisions

**Zero dependencies in the root module.** Customers vendor this into
infrastructure tooling; a single `go get` with no transitive surface is worth
more than any helper library. Parquet needs `parquet-go`, so it is a nested
module (`parquet/`) that users opt into. The e2e suite and examples are nested
modules for the same reason.

**Request structs, functional options only on `New`.** Options suit a
long-lived client (timeouts, retry, logging). Operations have many
interacting parameters that are easier to read, validate and document as one
struct, and a struct can be built incrementally and passed around.

**Tri-state booleans are `*bool`.** `create_changelogs`, `dispatch_events`,
`apply_save_hooks`, `cascade_nullable_fks`, `include_tags` and
`include_custom_fields` have server-side defaults that operators may change in
`PLUGINS_CONFIG`. The client sends these only when the caller sets them, so
server policy wins by default. `turbobulk.Bool(v)` keeps call sites short.

**Retries are for idempotent calls only.** GETs, polls and export submissions
(which are idempotent on the server) retry on 429/502/503/504 and transport
errors with exponential back-off, honouring `Retry-After`. Multipart uploads
are sent once: retrying a load that may have been accepted would double-insert.
A retry never fires once the request's own timeout has elapsed, so a slow
server is reported as a timeout rather than hammered.

**Three timeouts.** A JSON call and a 10 GB upload have nothing in common.
`WithRequestTimeout` bounds JSON calls and polls, `WithUploadTimeout` bounds
multipart loads, `WithDownloadTimeout` bounds export downloads. All are
per-attempt and compose with the caller's context.

**Polling: back-off plus failure grace.** `WaitForJob` starts polling at a
fraction of the interval and backs off to a cap, so short jobs finish promptly
and long jobs do not generate thousands of requests. Transient poll failures
(5xx, 429, connection errors) are tolerated for `WithPollFailureGrace` before
the wait fails; 401/403/404 stop immediately.

**Downloads never leak the token.** The first request to the TurboBulk download
endpoint carries the token with no `Accept: application/json` (which would make
the server answer with a JSON envelope). A 302 to object storage, or an
envelope from an older server, is followed without the `Authorization` header
and with a bounded hop count. Files are written to `<path>.part` and renamed.

**Errors carry the server's words.** `APIError.ErrorType` is the server's
`error_type` (`model_not_found`, `invalid_filter`, `file_size_exceeded`, …);
`JobFailedError.Issue()` is the parsed PostgreSQL diagnosis (constraint,
column, value, suggestion); `ValidationError.Errors` lists one `Issue` per
offending row, with pre-validation summaries flattened into their violations.
Sentinels (`ErrAuthentication`, `ErrPermissionDenied`, `ErrWritesDisabled`,
`ErrJobFailed`, `ErrValidation`, `ErrTimeout`, `ErrConnection`) support
`errors.Is` for callers who only need a category.

**403 classification.** NetBox uses 403 for three different things: an invalid
token on an endpoint that allows anonymous reads, a missing permission, and
TurboBulk's `enable_writes: False`. The client maps these to
`AuthenticationError`, `PermissionDeniedError` and `APIError{ErrWritesDisabled}`
by inspecting the detail text; the e2e suite pins the wording.

**Schema drift tolerance.** `Job`, `JobData`, `Schema` and `Field` decode the
fields they know and keep the raw JSON (`Raw`) so new server fields are
reachable with `Get`/`Int`/`String` before the client learns about them.

**User-Agent.** Every request sends `<application> netbox-turbobulk-go/<Version>`
so server operators can attribute traffic; `WithUserAgent` sets the application
part.

## Server behaviours the client accommodates

Observed against TurboBulk during development; see `e2e/` for the pinned tests.

- Unknown models are a `400` with `error_type` on the list and write
  endpoints but a bare `404` on `/models/<name>/`; the client sets
  `ErrorTypeModelNotFound` on the latter.
- Failed jobs are `errored` (NetBox's job framework) or `failed`; both are
  failures.
- Exports encode `custom_field_data` as a JSON string, not an object.
- `rows_affected` is not reported for loads and deletes; use `RowsInserted`,
  `RowsUpdated`, `RowsDeleted`, `RowsProcessed`.
- Full validation (`ValidationMode: full`) is skipped for dry runs because it
  needs merged rows.
- An unknown filter field fails the export job (`Cannot resolve keyword`)
  rather than being rejected up front; denied sensitive filters are a 400.

## Known server defects (as of TurboBulk v0.4.x)

Documented in the e2e suite with skips or logs so the suite stays green while
pointing at the cause:

- **TRB-48** Delete dry runs fail with `TransactionManagementError`
  (`e2e/delete_e2e_test.go`).
- **TRB-47** Filtered exports are never served from cache because the delete-detection
  row-count check compares the model's total row count with the filtered
  export's row count (`e2e/export_e2e_test.go`).
- **TRB-49** `validation_mode=full` validates nothing on inserts (the staging table has
  no primary keys yet), so invalid choice values are accepted; upserts by
  primary key are validated.
