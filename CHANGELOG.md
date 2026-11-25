# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-11-24

First release of the official Go client for the TurboBulk NetBox plugin,
consolidating the NetBox Labs draft and the client contributed by CoreWeave.

### Added

- `Client` with functional options: base URL/token (with `NETBOX_URL` /
  `NETBOX_TOKEN` fallback), custom `http.Client`, request/upload/download
  timeouts, retry policy, poll back-off, structured logging, progress callbacks
  and a `User-Agent` product token (`netbox-turbobulk-go/<version>`).
- `Load`, `Validate` and `Delete` with request structs covering every server
  parameter: modes, conflict fields or named constraint, validation modes,
  post-hooks, save hooks, changelog and event controls, branches, dry runs,
  key fields and nullable-FK cascading. Uploads stream from a path or any
  `io.Reader`, JSONL (plain or gzip) or Parquet.
- `Export` and `CheckExportCache` with cache-aware results: cache hits, forced
  refresh, conditional requests (`ClientCacheKey` + `ClientCacheVersion` → 304),
  cache probes, branch-scoped exports, and downloads that follow object-storage
  redirects and JSON envelopes without leaking credentials. Files are written
  atomically.
- `GetJob`, `WaitForJob` (back-off, timeout, transient-error grace,
  cancellation), `Download` and `DownloadJob`.
- `Models`, `ModelSchema` and `Template`, including `write_denied` and
  `export_only` flags and JSONL type metadata.
- Typed errors: `AuthenticationError`, `PermissionDeniedError`, `APIError`
  (with the server's `error_type`), `JobFailedError`, `ValidationError`,
  `ConnectionError`, plus sentinels for `errors.Is`. Pre-validation findings
  are flattened to one `Issue` per offending row.
- REST helpers: `RESTGet`, `RESTGetAll`, `RESTList[T]`, `RESTPost`,
  `RESTDelete`, `ObjectTypeID`; and `NewRequest`/`Do`/`CheckResponse` escape
  hatches.
- JSONL helpers (`WriteJSONL`, `ReadJSONL`, streaming writer and reader).
- Nested module `parquet/` with streaming Parquet writer/reader helpers.
- End-to-end suite (`e2e/`, build tag `e2e`) exercised against a real NetBox
  with TurboBulk, netbox-branching and permission-constrained users.
- Examples mirroring all of the Python client's (hello, device inventory,
  export/transform, interface bulk, cable connections, GPU datacenter cabling
  with a topology generator, post-hooks, branching, cached exports,
  validation, event streams, Parquet round trip), plus `verify` and `run-all`.
- Documentation set mirroring the Python client's: quick start, user guide,
  client guide, server API reference, branching, troubleshooting, design notes.
