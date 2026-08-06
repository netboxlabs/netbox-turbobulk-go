# TurboBulk Python-to-Go Port Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port the TurboBulk NetBox client library from Python to Go — library, tests, docs, and 14 example programs — against the unchanged TurboBulk server API.

**Architecture:** Two Go modules. The root module `github.com/netboxlabs/turbobulk` is a zero-dependency client library using functional options, `context.Context`, typed response structs, and an `errors.Is`/`errors.As` error hierarchy. A separate `examples/` module holds the 14 example programs and their helpers, and is the only place the Parquet dependency appears.

**Tech Stack:** Go 1.26.5, stdlib only in the root module (`net/http`, `mime/multipart`, `encoding/json`, `compress/gzip`), `github.com/parquet-go/parquet-go v0.30.1` in the examples module, `httptest` for tests.

**Source of truth:** The Python project at `/Users/dlanouette/code/netboxlabs/netbox-turbobulk-public`. Referred to below as `$PY`. Every task cites exact source paths and line ranges.

**Design spec:** `docs/superpowers/specs/2026-08-05-python-to-go-port-design.md`. Read it before starting; it records four decisions and their rejected alternatives.

## Global Constraints

- Root module path: `github.com/netboxlabs/turbobulk`. Examples module path: `github.com/netboxlabs/turbobulk/examples`.
- Go version: `1.26.5` (already in the existing `go.mod`).
- **The root module's `go.mod` must contain no `require` directives beyond the Go version.** Verified in CI. Any task that would add a root dependency is wrong.
- The examples module has exactly one external dependency: `github.com/parquet-go/parquet-go v0.30.1`, plus a `replace github.com/netboxlabs/turbobulk => ../`.
- `LICENSE` is copied byte-for-byte from `$PY/LICENSE`. SHA-256 must be `03253d4817321bdfe19db4159555ea2bf3cddfb6c839e71926bb747c67096ba6`.
- Server API is fixed and unchanged. Wire format is not negotiable — see "Behaviors that must survive the port" in the spec.
- Boolean form fields are the lowercase strings `"true"` / `"false"`, never `"True"` / `"1"`.
- `conflict_fields` and `key_fields` are sent as repeated form keys, never comma-joined.
- Example directory names use hyphens (`01-hello-turbobulk`), replacing Python's underscores.
- Every exported type, function, and method has a doc comment starting with its own name.
- Tests use `httptest.Server`. No test may make a real network call.
- `gofmt -l .` must produce no output; `go vet ./...` must be clean. Both modules.
- Commit after every task. Conventional-commit prefixes (`feat:`, `test:`, `docs:`, `chore:`).

## Verified Findings (do not re-derive)

These were confirmed by running code against `parquet-go v0.30.1` during planning:

1. **Never use `parquet.Optional` for the example helpers.** With an optional node, a Go zero value is written as `null` — writing `false` reads back as `nil`. Required nodes (`parquet.String()`, `parquet.Int(64)`, `parquet.Leaf(parquet.DoubleType)`, `parquet.Leaf(parquet.BooleanType)`) round-trip correctly.
2. **`parquet.Group` is a `map[string]Node`, so column order in the written file is alphabetical**, not the order columns were declared. This differs from PyArrow, which preserves declared order. Harmless for the server (it keys by column name) but do not write a test asserting declared order.
3. **`parquet.ReadFile[map[string]any]` panics** with `cannot construct parquet schema from value of type map[string]interface{}` — it ignores a passed schema. The working read path is `parquet.OpenFile` → `RowGroups()` → `parquet.NewRowGroupRowReader(rg)` → `ReadRows([]parquet.Row)`, mapping `Value.Column()` through `pf.Schema().Fields()[i].Name()`.
4. **Row count without a full scan:** `parquet.OpenFile(r, size).NumRows()`.

## File Structure

Root module (zero deps):

| File | Responsibility |
|---|---|
| `go.mod` | exists; unchanged except tidy |
| `LICENSE` | verbatim copy |
| `.gitignore` | Go-oriented replacement |
| `turbobulk.go` | package doc, `Version` const |
| `types.go` | response structs + custom JSON decoding |
| `errors.go` | `ErrTurboBulk` + 5 error types |
| `options.go` | internal `request` struct + all option types |
| `client.go` | `Client`, `New`, transport, `checkResponse` |
| `models.go` | `Models`, `ModelSchema`, `Template` |
| `load.go` | `Load`, `Validate`, `Delete` (multipart) |
| `jobs.go` | `JobStatus`, `WaitForJob`, `Progress`, `LogProgress` |
| `export.go` | `Export`, `CheckExportCache`, `downloadExportFile` |
| `rest.go` | `RESTGet`, `RESTGetAll`, `ContentTypeID` |
| `*_test.go` | one test file per source file above |
| `internal/testutil/` | shared `httptest` helpers for tests |

Examples module:

| Path | Responsibility |
|---|---|
| `examples/go.mod` | parquet-go dep + replace directive |
| `examples/internal/jsonlutil/` | JSONL create/read/count/stream |
| `examples/internal/parquetutil/` | Parquet create/read/count/merge + schemas |
| `examples/internal/topology/` | GPU spine-leaf generator |
| `examples/internal/runner/` | flags, client bootstrap, output formatting |
| `examples/NN-name/main.go` | 12 numbered examples |
| `examples/verify/main.go` | installation verifier |
| `examples/run-all/main.go` | sequential example runner |

Docs: `README.md`, `CHANGELOG.md`, `SECURITY.md`, `docs/{index,quickstart,user-guide,api-reference,client,branching,troubleshooting}.md`, `.github/workflows/ci.yml`.

---

## Phase 1: Library Foundation

### Task 1: Repo scaffolding, LICENSE, response types

**Files:**
- Create: `LICENSE` (copy), `.gitignore`, `turbobulk.go`, `types.go`
- Test: `types_test.go`

**Interfaces:**
- Consumes: nothing (first task).
- Produces: `turbobulk.Version` (string const) and the response types `JobResult`, `JobData`, `JobError`, `PostHookResult`, `ExportResult`, `ModelInfo`, `ModelSchema`, `SchemaField`. Task 2's `JobFailedError` embeds `*JobResult`; every later library task returns one of these.

**Background:** every struct carries a `Raw map[string]json.RawMessage` holding the complete decoded object, so server fields not modeled here stay reachable. This requires a custom `UnmarshalJSON` on each type: decode into `Raw` first, then decode the known fields. Response shapes are documented in `$PY/docs/api-reference.md:189-215` (load), `:251-275` (delete), `:315-362` (export), and `:399-468` (job status).

- [ ] **Step 1: Copy LICENSE and verify checksum**

```bash
cp /Users/dlanouette/code/netboxlabs/netbox-turbobulk-public/LICENSE LICENSE
shasum -a 256 LICENSE
# MUST print: 03253d4817321bdfe19db4159555ea2bf3cddfb6c839e71926bb747c67096ba6
```

If the checksum differs, stop — the copy is wrong.

- [ ] **Step 2: Write `.gitignore`**

The Python `.gitignore` is 150 lines of Python tooling that means nothing here. Replace it:

```gitignore
# Binaries
*.exe
*.dll
*.so
*.dylib

# Test binaries and coverage
*.test
*.out
coverage.txt

# Go workspace
go.work
go.work.sum

# Dependency directories
vendor/

# IDE
.idea/
.vscode/
*.swp
*.swo
*~

# OS
.DS_Store
Thumbs.db

# Example data artifacts
examples/data/*.parquet
examples/data/*.jsonl
examples/data/*.jsonl.gz
!examples/data/.gitkeep
```

- [ ] **Step 3: Write `turbobulk.go`**

```go
// Package turbobulk provides a Go client for the TurboBulk NetBox plugin,
// which performs high-performance bulk data operations against NetBox.
//
// The client requires NetBox Cloud or NetBox Enterprise with TurboBulk enabled.
// Write operations (Load, Delete) additionally require enable_writes: True in
// the server's plugin configuration.
//
// Construct a client with New, which reads NETBOX_URL and NETBOX_TOKEN from the
// environment when WithBaseURL and WithToken are not supplied:
//
//	c, err := turbobulk.New()
//	if err != nil {
//		return err
//	}
//	res, err := c.Load(ctx, "dcim.site", "sites.jsonl.gz")
//	if err != nil {
//		return err
//	}
//	fmt.Println(res.Data.RowsAffected)
package turbobulk

// Version is the released version of this client library.
const Version = "0.1.13"
```

`0.1.13` matches `$PY/pyproject.toml` and `$PY/src/turbobulk_client/__init__.py`. (Note: `$PY/CHANGELOG.md`'s newest entry says `0.1.3`. The Python repo is internally inconsistent there; follow `pyproject.toml`, and see Task 26 for how the CHANGELOG handles this.)

- [ ] **Step 4: Write the failing test `types_test.go`**

```go
package turbobulk

import (
	"encoding/json"
	"testing"
)

func TestJobResultDecodesKnownAndUnknownFields(t *testing.T) {
	const body = `{
		"job_id": "550e8400-e29b-41d4-a716-446655440000",
		"name": "Bulk Load",
		"status": "completed",
		"created": "2024-01-15T10:00:00Z",
		"started": "2024-01-15T10:00:01Z",
		"completed": "2024-01-15T10:00:15Z",
		"user": "admin",
		"duration_seconds": 14.5,
		"data": {
			"model": "dcim.device",
			"mode": "insert",
			"rows_processed": 10000,
			"rows_inserted": 10000,
			"tags_processed": 5000,
			"post_hooks": {
				"fix_counters": {"success": true, "rows_updated": 50}
			},
			"some_future_field": "kept in Raw"
		},
		"error": null,
		"another_future_field": 42
	}`

	var got JobResult
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if got.JobID != "550e8400-e29b-41d4-a716-446655440000" {
		t.Errorf("JobID = %q", got.JobID)
	}
	if got.Status != "completed" {
		t.Errorf("Status = %q, want completed", got.Status)
	}
	if got.Created == nil || got.Created.Year() != 2024 {
		t.Errorf("Created = %v, want a 2024 timestamp", got.Created)
	}
	if got.DurationSeconds == nil || *got.DurationSeconds != 14.5 {
		t.Errorf("DurationSeconds = %v, want 14.5", got.DurationSeconds)
	}
	if got.Data == nil {
		t.Fatal("Data = nil")
	}
	if got.Data.RowsInserted != 10000 {
		t.Errorf("Data.RowsInserted = %d, want 10000", got.Data.RowsInserted)
	}
	if got.Data.TagsProcessed != 5000 {
		t.Errorf("Data.TagsProcessed = %d, want 5000", got.Data.TagsProcessed)
	}
	hook, ok := got.Data.PostHooks["fix_counters"]
	if !ok {
		t.Fatal("PostHooks missing fix_counters")
	}
	if !hook.Success || hook.RowsUpdated != 50 {
		t.Errorf("PostHooks[fix_counters] = %+v", hook)
	}
	if _, ok := got.Raw["another_future_field"]; !ok {
		t.Error("Raw missing another_future_field")
	}
	if _, ok := got.Data.Raw["some_future_field"]; !ok {
		t.Error("Data.Raw missing some_future_field")
	}
}

func TestJobResultDecodesNullTimestamps(t *testing.T) {
	const body = `{"job_id":"x","status":"pending","started":null,"completed":null,"duration_seconds":null}`

	var got JobResult
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.Started != nil {
		t.Errorf("Started = %v, want nil", got.Started)
	}
	if got.DurationSeconds != nil {
		t.Errorf("DurationSeconds = %v, want nil", got.DurationSeconds)
	}
}

func TestJobDataDecodesDryRunShape(t *testing.T) {
	const body = `{"model":"dcim.device","mode":"insert","dry_run":true,"valid":true,"rows":1000,"errors":[],"warnings":[]}`

	var got JobData
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !got.DryRun || !got.Valid {
		t.Errorf("DryRun=%v Valid=%v, want both true", got.DryRun, got.Valid)
	}
	if got.Rows != 1000 {
		t.Errorf("Rows = %d, want 1000", got.Rows)
	}
	if len(got.Errors) != 0 {
		t.Errorf("Errors = %v, want empty", got.Errors)
	}
}

func TestJobDataDecodesDeleteDryRunShape(t *testing.T) {
	const body = `{"model":"dcim.device","dry_run":true,"valid":true,"rows":500,"fks_would_nullify":25}`

	var got JobData
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.FKsWouldNullify != 25 {
		t.Errorf("FKsWouldNullify = %d, want 25", got.FKsWouldNullify)
	}
}

func TestJobDataDecodesStructuredError(t *testing.T) {
	const body = `{
		"model": "dcim.device",
		"rows_processed": 500,
		"success": false,
		"error": {
			"error_type": "foreign_key",
			"message": "Foreign key violation: site_id=999",
			"column": "site_id",
			"value": "999",
			"referenced_table": "dcim_site",
			"suggestion": "Ensure referenced site exists before inserting"
		}
	}`

	var got JobData
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.Success {
		t.Error("Success = true, want false")
	}
	if got.Error == nil {
		t.Fatal("Error = nil")
	}
	if got.Error.ErrorType != "foreign_key" {
		t.Errorf("Error.ErrorType = %q", got.Error.ErrorType)
	}
	if got.Error.Column != "site_id" {
		t.Errorf("Error.Column = %q", got.Error.Column)
	}
}

func TestModelSchemaDecodesFields(t *testing.T) {
	const body = `{
		"app_label": "dcim",
		"model_name": "site",
		"db_table": "dcim_site",
		"verbose_name": "site",
		"primary_key_field": "id",
		"unique_constraints": [["name", "tenant"]],
		"supports_custom_fields": true,
		"supports_tags": true,
		"fields": [
			{"name":"id","type":"BigAutoField","db_type":"bigint","arrow_type":"int64","primary_key":true,"unique":true,"nullable":false,"foreign_key":null,"max_length":null,"default":null},
			{"name":"site","type":"ForeignKey","db_type":"bigint","arrow_type":"int64","primary_key":false,"unique":false,"nullable":false,"foreign_key":"dcim.site","max_length":null,"default":null},
			{"name":"status","type":"CharField","db_type":"varchar(50)","arrow_type":"string","primary_key":false,"unique":false,"nullable":false,"foreign_key":null,"max_length":50,"default":"active"}
		],
		"some_future_field": 1
	}`

	var got ModelSchema
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if len(got.Fields) != 3 {
		t.Fatalf("len(Fields) = %d, want 3", len(got.Fields))
	}
	if !got.Fields[0].PrimaryKey {
		t.Error("Fields[0].PrimaryKey = false, want true")
	}
	if got.Fields[1].ForeignKey != "dcim.site" {
		t.Errorf("Fields[1].ForeignKey = %q", got.Fields[1].ForeignKey)
	}
	if got.Fields[2].Default != "active" {
		t.Errorf("Fields[2].Default = %v, want active", got.Fields[2].Default)
	}

	// Field names come from the real endpoint, not an invented shape:
	// docs/api-reference.md documents db_table, not table.
	if got.DBTable != "dcim_site" {
		t.Errorf("DBTable = %q, want dcim_site", got.DBTable)
	}
	if got.VerboseName != "site" {
		t.Errorf("VerboseName = %q, want site", got.VerboseName)
	}
	if got.PrimaryKeyField != "id" {
		t.Errorf("PrimaryKeyField = %q, want id", got.PrimaryKeyField)
	}
	if len(got.UniqueConstraints) != 1 || len(got.UniqueConstraints[0]) != 2 {
		t.Errorf("UniqueConstraints = %v, want one two-column constraint", got.UniqueConstraints)
	}
	if !got.SupportsCustomFields || !got.SupportsTags {
		t.Errorf("SupportsCustomFields=%v SupportsTags=%v, want both true",
			got.SupportsCustomFields, got.SupportsTags)
	}
	if got.Fields[0].DBType != "bigint" || got.Fields[0].ArrowType != "int64" {
		t.Errorf("Fields[0] db_type=%q arrow_type=%q", got.Fields[0].DBType, got.Fields[0].ArrowType)
	}
	if !got.Fields[0].Unique {
		t.Error("Fields[0].Unique = false, want true")
	}
	if got.Fields[2].MaxLength == nil || *got.Fields[2].MaxLength != 50 {
		t.Errorf("Fields[2].MaxLength = %v, want 50", got.Fields[2].MaxLength)
	}
	if got.Fields[0].MaxLength != nil {
		t.Errorf("Fields[0].MaxLength = %v, want nil for an explicit JSON null", got.Fields[0].MaxLength)
	}
	if _, ok := got.Raw["some_future_field"]; !ok {
		t.Error("ModelSchema.Raw did not retain the unmodeled field")
	}
	if _, ok := got.Fields[0].Raw["arrow_type"]; !ok {
		t.Error("SchemaField.Raw was not populated")
	}
}

func TestModelInfoDecodesRealListShape(t *testing.T) {
	const body = `{
		"app_label": "dcim",
		"model_name": "device",
		"full_name": "dcim.device",
		"db_table": "dcim_device",
		"verbose_name": "device",
		"supports_custom_fields": true,
		"supports_tags": true,
		"some_future_field": "kept"
	}`

	var got ModelInfo
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.FullName != "dcim.device" {
		t.Errorf("FullName = %q, want dcim.device", got.FullName)
	}
	if got.DBTable != "dcim_device" {
		t.Errorf("DBTable = %q, want dcim_device", got.DBTable)
	}
	if got.VerboseName != "device" {
		t.Errorf("VerboseName = %q, want device", got.VerboseName)
	}
	if !got.SupportsCustomFields || !got.SupportsTags {
		t.Error("SupportsCustomFields/SupportsTags did not decode")
	}
	if _, ok := got.Raw["some_future_field"]; !ok {
		t.Error("ModelInfo.Raw did not retain the unmodeled field")
	}
}

func TestLeafTypesPopulateRaw(t *testing.T) {
	var he JobError
	if err := json.Unmarshal([]byte(`{"error_type":"fk","message":"m","future":1}`), &he); err != nil {
		t.Fatalf("JobError Unmarshal: %v", err)
	}
	if he.ErrorType != "fk" {
		t.Errorf("ErrorType = %q", he.ErrorType)
	}
	if _, ok := he.Raw["future"]; !ok {
		t.Error("JobError.Raw was not populated")
	}

	var ph PostHookResult
	if err := json.Unmarshal([]byte(`{"success":true,"rows_updated":50,"future":2}`), &ph); err != nil {
		t.Fatalf("PostHookResult Unmarshal: %v", err)
	}
	if !ph.Success || ph.RowsUpdated != 50 {
		t.Errorf("PostHookResult = %+v", ph)
	}
	if _, ok := ph.Raw["future"]; !ok {
		t.Error("PostHookResult.Raw was not populated")
	}
}

func TestExportResultDecodesCacheHit(t *testing.T) {
	const body = `{
		"status": "completed",
		"cached": true,
		"cache_key": "abc123def456",
		"cache_created_at": "2025-01-24T10:00:00Z",
		"download_url": "/api/plugins/turbobulk/cache/abc123def456/download/",
		"file_size_bytes": 524288,
		"row_count": 1000,
		"model": "dcim.device"
	}`

	var got ExportResult
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !got.Cached {
		t.Error("Cached = false, want true")
	}
	if got.CacheKey != "abc123def456" {
		t.Errorf("CacheKey = %q", got.CacheKey)
	}
	if got.FileSizeBytes != 524288 {
		t.Errorf("FileSizeBytes = %d", got.FileSizeBytes)
	}
	if got.RowCount != 1000 {
		t.Errorf("RowCount = %d", got.RowCount)
	}
	if got.Status != "completed" {
		t.Errorf("embedded JobResult.Status = %q, want completed", got.Status)
	}
	if _, ok := got.Raw["cache_key"]; !ok {
		t.Error("ExportResult.Raw (via the embedded JobResult) was not populated")
	}
}

func TestExportResultDecodesCacheMiss(t *testing.T) {
	const body = `{"cached":false,"data_changed":true,"message":"Cache invalidated or not found, call again to generate"}`

	var got ExportResult
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.Cached {
		t.Error("Cached = true, want false")
	}
	if !got.DataChanged {
		t.Error("DataChanged = false, want true")
	}
}
```

- [ ] **Step 5: Run the test to verify it fails**

Run: `go test ./... -run TestJobResult -v`
Expected: FAIL — `undefined: JobData`, `JobResult has no field Created`, etc.

- [ ] **Step 6: Write `types.go`**

```go
package turbobulk

import (
	"encoding/json"
	"time"
)

// JobResult is the status and outcome of a bulk operation job.
type JobResult struct {
	JobID           string     `json:"job_id"`
	Name            string     `json:"name"`
	Status          string     `json:"status"`
	User            string     `json:"user"`
	Error           string     `json:"error"`
	StatusURL       string     `json:"status_url"`
	Message         string     `json:"message"`
	Created         *time.Time `json:"created"`
	Started         *time.Time `json:"started"`
	Completed       *time.Time `json:"completed"`
	DurationSeconds *float64   `json:"duration_seconds"`
	DryRun          bool       `json:"dry_run"`
	Data            *JobData   `json:"data"`

	// Raw holds every field of the decoded response, including those not
	// modeled above.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a job result, retaining the complete response in Raw.
func (r *JobResult) UnmarshalJSON(b []byte) error {
	type plain JobResult // strips JobResult's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(r)); err != nil {
		return err
	}
	return json.Unmarshal(b, &r.Raw)
}

// JobData is the operation-specific payload of a JobResult. Which fields are
// populated depends on the operation and on whether it was a dry run.
type JobData struct {
	Model              string                    `json:"model"`
	Mode               string                    `json:"mode"`
	RowsProcessed      int                       `json:"rows_processed"`
	RowsInserted       int                       `json:"rows_inserted"`
	RowsUpdated        int                       `json:"rows_updated"`
	RowsDeleted        int                       `json:"rows_deleted"`
	RowsAffected       int                       `json:"rows_affected"`
	TagsProcessed      int                       `json:"tags_processed"`
	DryRun             bool                      `json:"dry_run"`
	Valid              bool                      `json:"valid"`
	Success            bool                      `json:"success"`
	Rows               int                       `json:"rows"`
	FKsWouldNullify    int                       `json:"fks_would_nullify"`
	Errors             []any                     `json:"errors"`
	Warnings           []any                     `json:"warnings"`
	PostHooks          map[string]PostHookResult `json:"post_hooks"`
	EventDispatchJobID string                    `json:"event_dispatch_job_id"`
	FileURL            string                    `json:"file_url"`
	FilePath           string                    `json:"file_path"`
	Error              *JobError                 `json:"error"`

	// Raw holds every field of the decoded data object, including those not
	// modeled above.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes job data, retaining the complete object in Raw.
func (d *JobData) UnmarshalJSON(b []byte) error {
	type plain JobData // strips JobData's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(d)); err != nil {
		return err
	}
	return json.Unmarshal(b, &d.Raw)
}

// JobError is the structured error a failed job reports.
type JobError struct {
	ErrorType       string `json:"error_type"`
	Message         string `json:"message"`
	Column          string `json:"column"`
	Value           string `json:"value"`
	ReferencedTable string `json:"referenced_table"`
	Suggestion      string `json:"suggestion"`

	// Raw holds every field of the decoded object.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a job error, retaining the complete object in Raw.
func (e *JobError) UnmarshalJSON(b []byte) error {
	type plain JobError // strips JobError's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(e)); err != nil {
		return err
	}
	return json.Unmarshal(b, &e.Raw)
}

// PostHookResult is the outcome of a single post-operation hook.
type PostHookResult struct {
	Success     bool `json:"success"`
	RowsUpdated int  `json:"rows_updated"`

	// Raw holds every field of the decoded object.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a post-hook result, retaining the complete object in Raw.
func (h *PostHookResult) UnmarshalJSON(b []byte) error {
	type plain PostHookResult // strips PostHookResult's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(h)); err != nil {
		return err
	}
	return json.Unmarshal(b, &h.Raw)
}

// ExportResult is the outcome of an export. It embeds JobResult because an
// export returns either a job result (cache miss, HTTP 202) or a bare cache
// descriptor (cache hit, HTTP 200) from the same call.
type ExportResult struct {
	JobResult

	Cached         bool       `json:"cached"`
	CacheKey       string     `json:"cache_key"`
	CacheCreatedAt *time.Time `json:"cache_created_at"`
	DownloadURL    string     `json:"download_url"`
	FileSizeBytes  int64      `json:"file_size_bytes"`
	RowCount       int        `json:"row_count"`
	DataChanged    bool       `json:"data_changed"`

	// StatusCode is the HTTP status the export call returned: 200 for a cache
	// hit, 202 for a new job, 304 when the caller's cached copy is current.
	// It is set by the client, not decoded from the body.
	StatusCode int `json:"-"`

	// Path is where the downloaded file was written on the local filesystem.
	// Empty when nothing was downloaded. Set by the client, not decoded.
	Path string `json:"-"`
}

// UnmarshalJSON decodes an export response into both the embedded JobResult
// and the export-specific fields.
//
// An anonymous struct is used for the outer fields rather than a defined type:
// any type whose underlying struct embeds JobResult would inherit JobResult's
// promoted UnmarshalJSON and decode only the embedded part. Anonymous structs
// have no promoted methods.
func (r *ExportResult) UnmarshalJSON(b []byte) error {
	if err := r.JobResult.UnmarshalJSON(b); err != nil {
		return err
	}
	var w struct {
		Cached         bool       `json:"cached"`
		CacheKey       string     `json:"cache_key"`
		CacheCreatedAt *time.Time `json:"cache_created_at"`
		DownloadURL    string     `json:"download_url"`
		FileSizeBytes  int64      `json:"file_size_bytes"`
		RowCount       int        `json:"row_count"`
		DataChanged    bool       `json:"data_changed"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	r.Cached, r.CacheKey, r.CacheCreatedAt = w.Cached, w.CacheKey, w.CacheCreatedAt
	r.DownloadURL, r.FileSizeBytes = w.DownloadURL, w.FileSizeBytes
	r.RowCount, r.DataChanged = w.RowCount, w.DataChanged
	return nil
}

// ModelInfo identifies a model TurboBulk can operate on. Field names follow
// the list endpoint documented in docs/api-reference.md.
type ModelInfo struct {
	AppLabel             string `json:"app_label"`
	ModelName            string `json:"model_name"`
	FullName             string `json:"full_name"`
	DBTable              string `json:"db_table"`
	VerboseName          string `json:"verbose_name"`
	SupportsCustomFields bool   `json:"supports_custom_fields"`
	SupportsTags         bool   `json:"supports_tags"`

	// Raw holds every field of the decoded object, including those not
	// modeled above.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes model info, retaining the complete object in Raw.
func (m *ModelInfo) UnmarshalJSON(b []byte) error {
	type plain ModelInfo // strips ModelInfo's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(m)); err != nil {
		return err
	}
	return json.Unmarshal(b, &m.Raw)
}

// ModelSchema is the field-level schema of a single model.
type ModelSchema struct {
	AppLabel             string        `json:"app_label"`
	ModelName            string        `json:"model_name"`
	DBTable              string        `json:"db_table"`
	VerboseName          string        `json:"verbose_name"`
	Fields               []SchemaField `json:"fields"`
	PrimaryKeyField      string        `json:"primary_key_field"`
	UniqueConstraints    [][]string    `json:"unique_constraints"`
	SupportsCustomFields bool          `json:"supports_custom_fields"`
	SupportsTags         bool          `json:"supports_tags"`

	// Raw holds every field of the decoded object, including those not
	// modeled above.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a model schema, retaining the complete object in Raw.
func (s *ModelSchema) UnmarshalJSON(b []byte) error {
	type plain ModelSchema // strips ModelSchema's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(s)); err != nil {
		return err
	}
	return json.Unmarshal(b, &s.Raw)
}

// SchemaField describes one field of a model.
type SchemaField struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	DBType     string `json:"db_type"`
	ArrowType  string `json:"arrow_type"`
	Nullable   bool   `json:"nullable"`
	PrimaryKey bool   `json:"primary_key"`
	Unique     bool   `json:"unique"`
	ForeignKey string `json:"foreign_key"`
	Choices    any    `json:"choices"`
	MaxLength  *int   `json:"max_length"`
	Default    any    `json:"default"`

	// Raw holds every field of the decoded object, including those not
	// modeled above.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a schema field, retaining the complete object in Raw.
func (f *SchemaField) UnmarshalJSON(b []byte) error {
	type plain SchemaField // strips SchemaField's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(f)); err != nil {
		return err
	}
	return json.Unmarshal(b, &f.Raw)
}
```

Note on the shape of these `UnmarshalJSON` methods: each declares a local `type plain X` to strip its own method set before decoding, which is what keeps the call from recursing. This cannot be factored into a shared generic helper — Go does not permit `type plain T` where `T` is a type parameter. The four-line pattern repeats per type; the field declarations do not.


- [ ] **Step 7: Run tests to verify they pass**

Run: `go test ./... -v`
Expected: PASS, all eleven types tests.

- [ ] **Step 8: Verify formatting and vet**

Run: `gofmt -l . && go vet ./...`
Expected: no output.

- [ ] **Step 9: Commit**

```bash
git add LICENSE .gitignore turbobulk.go types.go types_test.go go.mod
git commit -m "feat: add module scaffolding, LICENSE, and typed response structs"
```

---
### Task 2: Error hierarchy

**Files:**
- Create: `errors.go`, `errors_test.go`

**Interfaces:**
- Consumes: `JobResult` from Task 1, which `JobFailedError` carries.
- Produces: `ErrTurboBulk` (sentinel) and the types `*AuthError`, `*JobFailedError`, `*ValidationError`, `*ConnectionError`, `*HTTPError`. Every later task uses these for error returns.

- [ ] **Step 1: Write the failing test `errors_test.go`**

```go
package turbobulk

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestAllErrorsUnwrapToSentinel(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"auth", &AuthError{StatusCode: 403, Detail: "nope"}},
		{"jobFailed", &JobFailedError{Msg: "boom"}},
		{"validation", &ValidationError{Msg: "bad"}},
		{"connection", &ConnectionError{Op: "get", Err: errors.New("dial")}},
		{"http", &HTTPError{StatusCode: 500, Status: "500 Internal Server Error"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !errors.Is(tc.err, ErrTurboBulk) {
				t.Errorf("errors.Is(%T, ErrTurboBulk) = false, want true", tc.err)
			}
			if tc.err.Error() == "" {
				t.Error("Error() returned empty string")
			}
		})
	}
}

func TestErrorsAsSpecificTypes(t *testing.T) {
	var wrapped error = fmt.Errorf("context: %w", &AuthError{StatusCode: 401, Detail: "bad token"})

	var authErr *AuthError
	if !errors.As(wrapped, &authErr) {
		t.Fatal("errors.As did not match *AuthError")
	}
	if authErr.StatusCode != 401 {
		t.Errorf("StatusCode = %d, want 401", authErr.StatusCode)
	}

	var jobErr *JobFailedError
	if errors.As(wrapped, &jobErr) {
		t.Error("errors.As matched *JobFailedError on an *AuthError")
	}
}

func TestConnectionErrorUnwrapsTransportError(t *testing.T) {
	err := &ConnectionError{Op: "poll", Err: context.DeadlineExceeded}

	if !errors.Is(err, ErrTurboBulk) {
		t.Error("errors.Is(err, ErrTurboBulk) = false, want true")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Error("errors.Is(err, context.DeadlineExceeded) = false, want true")
	}
}

func TestAuthErrorIncludesHint(t *testing.T) {
	err := &AuthError{StatusCode: 403, Detail: "Invalid v1 token", Hint: "use nbt_ prefix"}
	got := err.Error()
	for _, want := range []string{"403", "Invalid v1 token", "use nbt_ prefix"} {
		if !strings.Contains(got, want) {
			t.Errorf("Error() = %q, missing %q", got, want)
		}
	}
}

func TestJobFailedErrorCarriesResult(t *testing.T) {
	res := &JobResult{JobID: "abc", Status: "errored"}
	err := &JobFailedError{Msg: "job failed", Result: res}
	if err.Result.JobID != "abc" {
		t.Errorf("Result.JobID = %q, want %q", err.Result.JobID, "abc")
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./... -run TestAllErrorsUnwrapToSentinel -v`
Expected: FAIL — `undefined: AuthError`, `undefined: ErrTurboBulk`, etc.

- [ ] **Step 3: Write `errors.go`**

```go
package turbobulk

import (
	"errors"
	"fmt"
	"strings"
)

// ErrTurboBulk is the sentinel that every error produced by this package
// unwraps to. It is the equivalent of the Python client's TurboBulkError base
// class: errors.Is(err, ErrTurboBulk) matches any client error, while errors.As
// reaches a specific type.
var ErrTurboBulk = errors.New("turbobulk")

// AuthError reports an authentication or authorization failure (HTTP 401/403).
// Hint carries the v2-token format guidance when the configured token does not
// look like a v2 token.
type AuthError struct {
	StatusCode int
	Detail     string
	Hint       string
}

func (e *AuthError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d Authentication failed", e.StatusCode)
	if e.Detail != "" {
		fmt.Fprintf(&b, ": %s", e.Detail)
	}
	if e.Hint != "" {
		fmt.Fprintf(&b, "\n\n%s", e.Hint)
	}
	return b.String()
}

// Unwrap reports ErrTurboBulk so errors.Is matches the package sentinel.
func (e *AuthError) Unwrap() error { return ErrTurboBulk }

// JobFailedError reports a bulk job that finished in the errored or failed
// state. Result holds the full job status response.
type JobFailedError struct {
	Msg    string
	Result *JobResult
}

func (e *JobFailedError) Error() string { return e.Msg }

// Unwrap reports ErrTurboBulk so errors.Is matches the package sentinel.
func (e *JobFailedError) Unwrap() error { return ErrTurboBulk }

// ValidationError reports a dry-run or pre-validation failure. Errors holds the
// server's error entries, whose element shape the API does not specify.
type ValidationError struct {
	Msg    string
	Errors []any
}

func (e *ValidationError) Error() string { return e.Msg }

// Unwrap reports ErrTurboBulk so errors.Is matches the package sentinel.
func (e *ValidationError) Unwrap() error { return ErrTurboBulk }

// ConnectionError reports a transport-level failure. Op names the operation
// that failed and Err is the underlying error, which stays reachable through
// errors.Is and errors.As.
type ConnectionError struct {
	Op  string
	Err error
}

func (e *ConnectionError) Error() string {
	return fmt.Sprintf("turbobulk: %s: %v", e.Op, e.Err)
}

// Unwrap reports both ErrTurboBulk and the wrapped transport error, so
// errors.Is matches the package sentinel and errors such as
// context.DeadlineExceeded alike.
func (e *ConnectionError) Unwrap() []error { return []error{ErrTurboBulk, e.Err} }

// HTTPError reports a non-2xx response that is not an authentication failure.
type HTTPError struct {
	StatusCode int
	Status     string
	Body       []byte
}

func (e *HTTPError) Error() string {
	if len(e.Body) == 0 {
		return fmt.Sprintf("turbobulk: HTTP %s", e.Status)
	}
	return fmt.Sprintf("turbobulk: HTTP %s: %s", e.Status, truncate(string(e.Body), 512))
}

// Unwrap reports ErrTurboBulk so errors.Is matches the package sentinel.
func (e *HTTPError) Unwrap() error { return ErrTurboBulk }

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
```

Note `ConnectionError.Unwrap` returns `[]error` (multi-error unwrap, Go 1.20+) so both the sentinel and the transport error match. The other four return a single `error`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./... -v`
Expected: PASS, the five error tests plus Task 1's.

- [ ] **Step 5: Verify formatting and vet**

Run: `gofmt -l . && go vet ./...`
Expected: no output from either.

- [ ] **Step 6: Commit**

```bash
git add errors.go errors_test.go
git commit -m "feat: add error hierarchy with ErrTurboBulk sentinel"
```

---

### Task 3: Options system

**Files:**
- Create: `options.go`, `options_test.go`

**Interfaces:**
- Consumes: `Progress` (declared here as a struct; `LogProgress` arrives in Task 6).
- Produces: the internal `request` struct and `clientConfig` struct, the option interfaces `ClientOption`, `LoadOption`, `DeleteOption`, `ExportOption`, `TemplateOption`, `WaitOption`, and every exported `With*` constructor. Tasks 4-8 consume these.

**Background:** every option mutates one internal `request` struct. Options valid for more than one call type are written once as a concrete type implementing several `apply*` methods. This gives compile-time rejection of misapplied options — `WithMode` cannot be passed to `Delete`.

Option-to-call-type matrix (implement exactly this):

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
| `WithProgress` | yes | yes | yes | — | yes | yes |
| `WithOperationLabel` | — | — | — | — | yes | — |
| `WithOptionalFields` | — | — | — | yes | — | — |
| `WithBaseURL` | — | — | — | — | — | yes |
| `WithToken` | — | — | — | — | — | yes |
| `WithHTTPClient` | — | — | — | — | — | yes |
| `WithInsecureSkipVerify` | — | — | — | — | — | yes |

- [ ] **Step 1: Write the failing test `options_test.go`**

```go
package turbobulk

import (
	"net/url"
	"testing"
	"time"
)

func newTestRequest() *request {
	return &request{form: url.Values{}, body: map[string]any{}, wait: true}
}

func TestLoadOptionsSetFormFields(t *testing.T) {
	cases := []struct {
		name string
		opt  LoadOption
		key  string
		want []string
	}{
		{"mode", WithMode("upsert"), "mode", []string{"upsert"}},
		{"validationMode", WithValidationMode("full"), "validation_mode", []string{"full"}},
		{"conflictConstraint", WithConflictConstraint("uniq_name"), "conflict_constraint", []string{"uniq_name"}},
		{"conflictFields", WithConflictFields("name", "site_id"), "conflict_fields", []string{"name", "site_id"}},
		{"applySaveHooksTrue", WithApplySaveHooks(true), "apply_save_hooks", []string{"true"}},
		{"applySaveHooksFalse", WithApplySaveHooks(false), "apply_save_hooks", []string{"false"}},
		{"createChangelogsFalse", WithCreateChangelogs(false), "create_changelogs", []string{"false"}},
		{"dispatchEventsFalse", WithDispatchEvents(false), "dispatch_events", []string{"false"}},
		{"branch", WithBranch("feature-x"), "branch", []string{"feature-x"}},
		{"dryRun", WithDryRun(), "dry_run", []string{"true"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRequest()
			tc.opt.applyLoad(r)
			got := r.form[tc.key]
			if len(got) != len(tc.want) {
				t.Fatalf("form[%q] = %v, want %v", tc.key, got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("form[%q][%d] = %q, want %q", tc.key, i, got[i], tc.want[i])
				}
			}
		})
	}
}

func TestConflictFieldsAreRepeatedNotJoined(t *testing.T) {
	r := newTestRequest()
	WithConflictFields("name", "site_id", "tenant_id").applyLoad(r)

	got := r.form["conflict_fields"]
	if len(got) != 3 {
		t.Fatalf("len(conflict_fields) = %d, want 3 (must be repeated keys, not joined)", len(got))
	}
	for _, v := range got {
		if v == "name,site_id,tenant_id" {
			t.Fatal("conflict_fields was comma-joined; must be one entry per field")
		}
	}
}

func TestKeyFieldsAreRepeatedNotJoined(t *testing.T) {
	r := newTestRequest()
	WithKeyFields("name", "site_id").applyDelete(r)

	got := r.form["key_fields"]
	if len(got) != 2 {
		t.Fatalf("len(key_fields) = %d, want 2", len(got))
	}
}

func TestDeleteOptionsSetFormFields(t *testing.T) {
	r := newTestRequest()
	WithCascadeNullableFKs(false).applyDelete(r)
	if got := r.form.Get("cascade_nullable_fks"); got != "false" {
		t.Errorf("cascade_nullable_fks = %q, want false", got)
	}
}

func TestPostHooksApplyToLoadAndDelete(t *testing.T) {
	hooks := map[string]bool{"fix_counters": false}

	load := newTestRequest()
	WithPostHooks(hooks).applyLoad(load)
	if load.postHooks == nil {
		t.Error("postHooks not set on a load request")
	}

	del := newTestRequest()
	WithPostHooks(hooks).applyDelete(del)
	if del.postHooks == nil {
		t.Error("postHooks not set on a delete request; the server accepts it on both")
	}
}

func TestExportOptionsSetJSONBody(t *testing.T) {
	r := newTestRequest()
	WithFilters(map[string]any{"site_id": 1}).applyExport(r)
	WithFields("id", "name").applyExport(r)
	WithFormat("parquet").applyExport(r)
	WithIncludeTags(false).applyExport(r)
	WithForceRefresh().applyExport(r)
	WithCheckCacheOnly().applyExport(r)
	WithClientCacheKey("abc123").applyExport(r)
	WithBranch("feature-x").applyExport(r)

	if _, ok := r.body["filters"]; !ok {
		t.Error("body missing filters")
	}
	if f, ok := r.body["fields"].([]string); !ok || len(f) != 2 {
		t.Errorf("body[fields] = %v, want 2 strings", r.body["fields"])
	}
	if r.body["format"] != "parquet" {
		t.Errorf("body[format] = %v, want parquet", r.body["format"])
	}
	if r.body["include_tags"] != false {
		t.Errorf("body[include_tags] = %v, want false", r.body["include_tags"])
	}
	if r.body["force_refresh"] != true {
		t.Errorf("body[force_refresh] = %v, want true", r.body["force_refresh"])
	}
	if r.body["check_cache_only"] != true {
		t.Errorf("body[check_cache_only] = %v, want true", r.body["check_cache_only"])
	}
	if r.body["client_cache_key"] != "abc123" {
		t.Errorf("body[client_cache_key] = %v", r.body["client_cache_key"])
	}
	if r.body["branch"] != "feature-x" {
		t.Errorf("body[branch] = %v", r.body["branch"])
	}
}

func TestExportOutputPathIsNotSentToServer(t *testing.T) {
	r := newTestRequest()
	WithOutputPath("/tmp/out.jsonl.gz").applyExport(r)

	if r.outputPath != "/tmp/out.jsonl.gz" {
		t.Errorf("outputPath = %q", r.outputPath)
	}
	if _, ok := r.body["output_path"]; ok {
		t.Error("output_path leaked into the request body; it is client-side only")
	}
}

func TestWithNoWaitClearsWait(t *testing.T) {
	r := newTestRequest()
	if !r.wait {
		t.Fatal("wait should default to true")
	}
	WithNoWait().applyLoad(r)
	if r.wait {
		t.Error("wait = true after WithNoWait, want false")
	}
}

func TestPollOptions(t *testing.T) {
	r := newTestRequest()
	WithPollInterval(250 * time.Millisecond).applyWait(r)
	WithPollTimeout(30 * time.Second).applyWait(r)
	WithOperationLabel("custom label").applyWait(r)

	if r.pollInterval != 250*time.Millisecond {
		t.Errorf("pollInterval = %v", r.pollInterval)
	}
	if r.pollTimeout != 30*time.Second {
		t.Errorf("pollTimeout = %v", r.pollTimeout)
	}
	if r.operationLabel != "custom label" {
		t.Errorf("operationLabel = %q", r.operationLabel)
	}
}

func TestWithProgressAppliesToRequestAndClient(t *testing.T) {
	called := 0
	fn := func(Progress) { called++ }

	r := newTestRequest()
	WithProgress(fn).applyLoad(r)
	if r.progress == nil {
		t.Fatal("request progress not set")
	}
	r.progress(Progress{})

	var cfg clientConfig
	WithProgress(fn).applyClient(&cfg)
	if cfg.progress == nil {
		t.Fatal("client progress not set")
	}
	cfg.progress(Progress{})

	if called != 2 {
		t.Errorf("progress callback called %d times, want 2", called)
	}
}

func TestTemplateOption(t *testing.T) {
	r := newTestRequest()
	if r.includeOptional {
		t.Fatal("includeOptional should default to false")
	}
	WithOptionalFields().applyTemplate(r)
	if !r.includeOptional {
		t.Error("includeOptional = false after WithOptionalFields")
	}
}

func TestClientOptions(t *testing.T) {
	var cfg clientConfig
	WithBaseURL("http://netbox:8080/").applyClient(&cfg)
	WithToken("nbt_abc.def").applyClient(&cfg)
	WithInsecureSkipVerify().applyClient(&cfg)

	if cfg.baseURL != "http://netbox:8080/" {
		t.Errorf("baseURL = %q (trailing slash is stripped in New, not here)", cfg.baseURL)
	}
	if cfg.token != "nbt_abc.def" {
		t.Errorf("token = %q", cfg.token)
	}
	if !cfg.insecureSkipVerify {
		t.Error("insecureSkipVerify = false")
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./... -run TestLoadOptions -v`
Expected: FAIL — `undefined: request`, `undefined: WithMode`, etc.

- [ ] **Step 3: Write `options.go`**

```go
package turbobulk

import (
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Default polling behavior, matching the Python client.
const (
	defaultPollInterval = 1 * time.Second
	defaultPollTimeout  = 1 * time.Hour
)

// request accumulates everything an option can set. Exactly one instance is
// built per API call and consumed by the method that owns it.
type request struct {
	form           url.Values
	body           map[string]any
	pollInterval   time.Duration
	pollTimeout    time.Duration
	progress       func(Progress)
	wait           bool
	outputPath     string
	includeOptional bool
	operationLabel string
}

func newRequest() *request {
	return &request{
		form:         url.Values{},
		body:         map[string]any{},
		pollInterval: defaultPollInterval,
		pollTimeout:  defaultPollTimeout,
		wait:         true,
	}
}

// clientConfig accumulates what ClientOption values set.
type clientConfig struct {
	baseURL            string
	token              string
	httpClient         *http.Client
	insecureSkipVerify bool
	progress           func(Progress)
}

// Option interfaces. Each call type accepts only the options valid for it, so
// misapplying an option is a compile error.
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

// Adapter types. Each implements the apply* methods for the call types its
// options are valid on, so each option is written exactly once.
type (
	loadOpt     func(*request) // Load only
	deleteOpt   func(*request) // Delete only
	exportOpt   func(*request) // Export only
	templateOpt func(*request) // Template only
	waitOpt     func(*request) // WaitForJob only
	writeOpt    func(*request) // Load + Delete
	commonOpt   func(*request) // Load + Delete + Export
	pollOpt     func(*request) // Load + Delete + Export + WaitForJob
)

func (f loadOpt) applyLoad(r *request)         { f(r) }
func (f deleteOpt) applyDelete(r *request)     { f(r) }
func (f exportOpt) applyExport(r *request)     { f(r) }
func (f templateOpt) applyTemplate(r *request) { f(r) }
func (f waitOpt) applyWait(r *request)         { f(r) }

func (f writeOpt) applyLoad(r *request)   { f(r) }
func (f writeOpt) applyDelete(r *request) { f(r) }

func (f commonOpt) applyLoad(r *request)   { f(r) }
func (f commonOpt) applyDelete(r *request) { f(r) }
func (f commonOpt) applyExport(r *request) { f(r) }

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
// manually to strip the Authorization header.
func WithHTTPClient(h *http.Client) ClientOption {
	return clientOpt(func(c *clientConfig) { c.httpClient = h })
}

// WithInsecureSkipVerify disables TLS certificate verification. It is the
// equivalent of the Python client's verify_ssl=False and should be used only
// against instances with self-signed certificates.
func WithInsecureSkipVerify() ClientOption {
	return clientOpt(func(c *clientConfig) { c.insecureSkipVerify = true })
}

// ---- Load-only options ----

// WithMode sets the load mode: "insert" (default) or "upsert".
func WithMode(mode string) LoadOption {
	return loadOpt(func(r *request) { r.form.Set("mode", mode) })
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

// WithValidationMode sets validation behavior: "none", "auto" (default), or
// "full".
func WithValidationMode(mode string) LoadOption {
	return loadOpt(func(r *request) { r.form.Set("validation_mode", mode) })
}

// WithPostHooks enables or disables individual post-operation hooks. The
// server accepts it on both load and delete.
func WithPostHooks(hooks map[string]bool) interface {
	LoadOption
	DeleteOption
} {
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
func WithCreateChangelogs(v bool) interface {
	LoadOption
	DeleteOption
} {
	return writeOpt(func(r *request) { r.form.Set("create_changelogs", strconv.FormatBool(v)) })
}

// WithDispatchEvents overrides the server's global event dispatch setting.
// Omitting this option leaves the global configuration in place.
func WithDispatchEvents(v bool) interface {
	LoadOption
	DeleteOption
} {
	return writeOpt(func(r *request) { r.form.Set("dispatch_events", strconv.FormatBool(v)) })
}

// WithDryRun validates the operation without committing any changes.
func WithDryRun() interface {
	LoadOption
	DeleteOption
} {
	return writeOpt(func(r *request) { r.form.Set("dry_run", "true") })
}

// ---- Load + Delete + Export options ----

// WithBranch targets a NetBox Branching branch by name.
func WithBranch(name string) interface {
	LoadOption
	DeleteOption
	ExportOption
} {
	return commonOpt(func(r *request) {
		r.form.Set("branch", name)
		r.body["branch"] = name
	})
}

// WithNoWait returns as soon as the job is submitted instead of polling for
// completion. Waiting is the default.
func WithNoWait() interface {
	LoadOption
	DeleteOption
	ExportOption
} {
	return commonOpt(func(r *request) { r.wait = false })
}

// ---- Export-only options ----

// WithFilters restricts the export to rows matching Django-style filters.
func WithFilters(f map[string]any) ExportOption {
	return exportOpt(func(r *request) { r.body["filters"] = f })
}

// WithFields limits the export to the named fields.
func WithFields(fields ...string) ExportOption {
	return exportOpt(func(r *request) { r.body["fields"] = fields })
}

// WithIncludeCustomFields controls inclusion of the custom_field_data column.
func WithIncludeCustomFields(v bool) ExportOption {
	return exportOpt(func(r *request) { r.body["include_custom_fields"] = v })
}

// WithIncludeTags controls inclusion of the tags column.
func WithIncludeTags(v bool) ExportOption {
	return exportOpt(func(r *request) { r.body["include_tags"] = v })
}

// WithFormat sets the export format: "jsonl" (default) or "parquet".
func WithFormat(f string) ExportOption {
	return exportOpt(func(r *request) { r.body["format"] = f })
}

// WithOutputPath sets where the downloaded export file is written. This is
// client-side only and is never sent to the server. Without it, the file goes
// to a temporary file.
func WithOutputPath(p string) ExportOption {
	return exportOpt(func(r *request) { r.outputPath = p })
}

// WithForceRefresh bypasses the export cache and generates a fresh export.
func WithForceRefresh() ExportOption {
	return exportOpt(func(r *request) { r.body["force_refresh"] = true })
}

// WithCheckCacheOnly reports cache status without creating a job on a miss.
func WithCheckCacheOnly() ExportOption {
	return exportOpt(func(r *request) { r.body["check_cache_only"] = true })
}

// WithClientCacheKey supplies the caller's cached version key, letting the
// server answer 304 Not Modified when the cached copy is current.
func WithClientCacheKey(k string) ExportOption {
	return exportOpt(func(r *request) { r.body["client_cache_key"] = k })
}

// ---- Polling options (Load + Delete + Export + WaitForJob) ----

// WithPollInterval sets the delay between job status polls. Defaults to one
// second.
func WithPollInterval(d time.Duration) interface {
	LoadOption
	DeleteOption
	ExportOption
	WaitOption
} {
	return pollOpt(func(r *request) { r.pollInterval = d })
}

// WithPollTimeout caps how long a job is polled before the call gives up.
// Defaults to one hour. Context cancellation is honored independently;
// whichever fires first ends the poll.
func WithPollTimeout(d time.Duration) interface {
	LoadOption
	DeleteOption
	ExportOption
	WaitOption
} {
	return pollOpt(func(r *request) { r.pollTimeout = d })
}

// WithProgress installs a callback invoked on each job status change. Passed to
// New it becomes the client-wide default; passed to a call it applies to that
// call only. See LogProgress for a callback that reproduces the Python
// client's verbose output.
func WithProgress(fn func(Progress)) interface {
	ClientOption
	LoadOption
	DeleteOption
	ExportOption
	WaitOption
} {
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
```

Two notes on the code above:

- `WithPostHooks` sets `r.postHooks`, so add `postHooks map[string]bool` to the `request` struct. It cannot go straight into `r.form` because it is JSON-encoded at send time (Task 5), and encoding here would duplicate that logic.
- Options valid on several call types return an anonymous interface (`interface{ LoadOption; DeleteOption }`). That is what produces the compile-time restriction. Do not simplify these to a single broad interface.

- [ ] **Step 4: Add `postHooks` to the request struct**

In the `request` struct add:

```go
	postHooks map[string]bool
```

- [ ] **Step 5: Add the Progress type**

`Progress` is referenced by `WithProgress` but owned by Task 6. Declare it in `options.go` now; Task 6 moves it to `jobs.go` along with `LogProgress`:

```go
// Progress reports a job status change to a callback installed by WithProgress.
type Progress struct {
	// Operation is a human-readable label such as "insert dcim.site".
	Operation string
	JobID     string
	Status    string
	Elapsed   time.Duration
	// Result is set only on the terminal event.
	Result *JobResult
}
```

- [ ] **Step 6: Run tests to verify they pass**

Run: `go test ./... -v`
Expected: PASS, all tests from Tasks 1-3.

- [ ] **Step 7: Verify formatting and vet**

Run: `gofmt -l . && go vet ./...`
Expected: no output.

- [ ] **Step 8: Commit**

```bash
git add options.go options_test.go
git commit -m "feat: add functional options with compile-time call-type restriction"
```

---

### Task 4: Client construction and transport

**Files:**
- Create: `client.go`, `client_test.go`, `internal/testutil/server.go`

**Interfaces:**
- Consumes: error types (Task 1), response types (Task 2), `clientConfig` and options (Task 3).
- Produces: `*Client` with unexported helpers `c.get`, `c.postJSON`, `c.postMultipart`, `c.checkResponse`, `c.apiBase`, and exported fields `BaseURL`, `Token`. Tasks 5-8 build every API method on these. Also produces `internal/testutil.NewServer` used by all later tests.

**Ports:** `$PY/src/turbobulk_client/client.py:33-91` (`__init__` and `_raise_for_status`).

- [ ] **Step 1: Write `internal/testutil/server.go`**

This is a helper, not a test, so it needs no failing-test step. Every later test uses it.

```go
// Package testutil provides HTTP test doubles shared by the turbobulk tests.
package testutil

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// Recorded is one request captured by a Server.
type Recorded struct {
	Method string
	Path   string
	Query  string
	Header http.Header
	Body   []byte
}

// Server is an httptest.Server that records every request it receives and
// serves responses from a caller-supplied handler.
type Server struct {
	*httptest.Server

	mu       sync.Mutex
	requests []Recorded
}

// NewServer starts a test server whose handler is fn. The server is closed
// when the test finishes.
func NewServer(t *testing.T, fn http.HandlerFunc) *Server {
	t.Helper()
	s := &Server{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := readAll(r)
		s.mu.Lock()
		s.requests = append(s.requests, Recorded{
			Method: r.Method,
			Path:   r.URL.Path,
			Query:  r.URL.RawQuery,
			Header: r.Header.Clone(),
			Body:   body,
		})
		s.mu.Unlock()
		fn(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

// Requests returns a copy of every request recorded so far.
func (s *Server) Requests() []Recorded {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Recorded, len(s.requests))
	copy(out, s.requests)
	return out
}

// Last returns the most recently recorded request, failing the test if none
// were received.
func (s *Server) Last(t *testing.T) Recorded {
	t.Helper()
	reqs := s.Requests()
	if len(reqs) == 0 {
		t.Fatal("no requests recorded")
	}
	return reqs[len(reqs)-1]
}

func readAll(r *http.Request) []byte {
	if r.Body == nil {
		return nil
	}
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, err := r.Body.Read(tmp)
		buf = append(buf, tmp[:n]...)
		if err != nil {
			break
		}
	}
	// Restore the body so the handler can read it too.
	r.Body = newReplayBody(buf)
	return buf
}
```

Add the small replay-body helper in the same file:

```go
import "bytes"
import "io"

func newReplayBody(b []byte) io.ReadCloser {
	return io.NopCloser(bytes.NewReader(b))
}
```

Merge the imports into the single import block; the split above is only for readability here.

- [ ] **Step 2: Write the failing test `client_test.go`**

These are the Go equivalents of `$PY/tests/test_client.py:17-52` (`TestClientInitialization`) and `:476-558` (`TestAuthErrorHandling`).

```go
package turbobulk

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/netboxlabs/turbobulk/internal/testutil"
)

func TestNewWithExplicitArgs(t *testing.T) {
	c, err := New(WithBaseURL("http://netbox:8080"), WithToken("test-token"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.BaseURL != "http://netbox:8080" {
		t.Errorf("BaseURL = %q", c.BaseURL)
	}
	if c.Token != "test-token" {
		t.Errorf("Token = %q", c.Token)
	}
}

func TestNewStripsTrailingSlash(t *testing.T) {
	c, err := New(WithBaseURL("http://netbox:8080/"), WithToken("test-token"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.BaseURL != "http://netbox:8080" {
		t.Errorf("BaseURL = %q, want no trailing slash", c.BaseURL)
	}
}

func TestNewFromEnvVars(t *testing.T) {
	t.Setenv("NETBOX_URL", "http://env-netbox:8080")
	t.Setenv("NETBOX_TOKEN", "env-token")

	c, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.BaseURL != "http://env-netbox:8080" {
		t.Errorf("BaseURL = %q", c.BaseURL)
	}
	if c.Token != "env-token" {
		t.Errorf("Token = %q", c.Token)
	}
}

func TestNewExplicitArgsBeatEnvVars(t *testing.T) {
	t.Setenv("NETBOX_URL", "http://env-netbox:8080")
	t.Setenv("NETBOX_TOKEN", "env-token")

	c, err := New(WithBaseURL("http://explicit:9090"), WithToken("explicit-token"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.BaseURL != "http://explicit:9090" {
		t.Errorf("BaseURL = %q, want the explicit value", c.BaseURL)
	}
}

func TestNewMissingURLFails(t *testing.T) {
	t.Setenv("NETBOX_URL", "")
	t.Setenv("NETBOX_TOKEN", "")

	_, err := New(WithToken("test-token"))
	if err == nil {
		t.Fatal("New succeeded with no URL, want error")
	}
	if !errors.Is(err, ErrTurboBulk) {
		t.Errorf("error does not unwrap to ErrTurboBulk: %v", err)
	}
	if !strings.Contains(err.Error(), "URL required") {
		t.Errorf("error = %q, want it to mention \"URL required\"", err)
	}
}

func TestNewMissingTokenFails(t *testing.T) {
	t.Setenv("NETBOX_URL", "")
	t.Setenv("NETBOX_TOKEN", "")

	_, err := New(WithBaseURL("http://netbox:8080"))
	if err == nil {
		t.Fatal("New succeeded with no token, want error")
	}
	if !strings.Contains(err.Error(), "token required") {
		t.Errorf("error = %q, want it to mention \"token required\"", err)
	}
}

// probe issues a GET through the client so transport behavior and error
// mapping can be tested before any public API method exists.
func probe(t *testing.T, c *Client) error {
	t.Helper()
	var out any
	return c.get(context.Background(), c.apiBase()+"/models/", nil, &out)
}

func TestAuthHeaderForV2Token(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`[]`))
	})
	c := mustClient(t, srv.URL, "nbt_key123.plaintextvalue")

	if err := probe(t, c); err != nil {
		t.Fatalf("probe: %v", err)
	}
	got := srv.Last(t).Header.Get("Authorization")
	if got != "Bearer nbt_key123.plaintextvalue" {
		t.Errorf("Authorization = %q, want Bearer for a v2 token", got)
	}
}

func TestAuthHeaderForV1Token(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`[]`))
	})
	c := mustClient(t, srv.URL, "0123456789abcdef0123456789abcdef01234567")

	if err := probe(t, c); err != nil {
		t.Fatalf("probe: %v", err)
	}
	got := srv.Last(t).Header.Get("Authorization")
	if got != "Token 0123456789abcdef0123456789abcdef01234567" {
		t.Errorf("Authorization = %q, want Token for a legacy token", got)
	}
}

func TestAuthError403WithNonNBTTokenIncludesHint(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"detail":"Invalid v1 token"}`))
	})
	c := mustClient(t, srv.URL, "plaintext-only-token-value-40chars0000")

	err := probe(t, c)
	var authErr *AuthError
	if !errors.As(err, &authErr) {
		t.Fatalf("error is %T, want *AuthError: %v", err, err)
	}
	msg := err.Error()
	for _, want := range []string{"nbt_", "v2 token"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error = %q, missing %q", msg, want)
		}
	}
}

func TestAuthError403WithNBTTokenHasNoHint(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"detail":"Invalid v2 token"}`))
	})
	c := mustClient(t, srv.URL, "nbt_key123456ab.plaintextvalue")

	err := probe(t, c)
	var authErr *AuthError
	if !errors.As(err, &authErr) {
		t.Fatalf("error is %T, want *AuthError", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "Invalid v2 token") {
		t.Errorf("error = %q, want the server detail", msg)
	}
	if strings.Contains(msg, "does not start with") {
		t.Errorf("error = %q, should not carry the v2 hint for an nbt_ token", msg)
	}
}

func TestAuthError401WithNonNBTTokenIncludesHint(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte(`{"detail":"Invalid v1 token"}`))
	})
	c := mustClient(t, srv.URL, "some-legacy-token")

	err := probe(t, c)
	if !strings.Contains(err.Error(), "nbt_") {
		t.Errorf("error = %q, missing the v2 hint", err)
	}
}

func TestWritesDisabledIsNotAnAuthError(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"detail":"TurboBulk write operations are disabled. Set 'enable_writes' to True in PLUGINS_CONFIG to enable."}`))
	})
	c := mustClient(t, srv.URL, "nbt_key123456ab.plaintextvalue")

	err := probe(t, c)
	var authErr *AuthError
	if errors.As(err, &authErr) {
		t.Fatal("writes-disabled 403 became an *AuthError; it must stay a plain *HTTPError")
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("error is %T, want *HTTPError", err)
	}
	msg := err.Error()
	for _, want := range []string{"write operations are disabled", "enable_writes"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error = %q, missing %q", msg, want)
		}
	}
}

func TestNonAuthErrorIsHTTPError(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"error":"boom"}`))
	})
	c := mustClient(t, srv.URL, "test-token")

	err := probe(t, c)
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("error is %T, want *HTTPError", err)
	}
	if httpErr.StatusCode != 500 {
		t.Errorf("StatusCode = %d, want 500", httpErr.StatusCode)
	}
}

func mustClient(t *testing.T, baseURL, token string) *Client {
	t.Helper()
	c, err := New(WithBaseURL(baseURL), WithToken(token))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}
```

- [ ] **Step 3: Run the test to verify it fails**

Run: `go test ./... -run TestNew -v`
Expected: FAIL — `undefined: New`, `undefined: Client`.

- [ ] **Step 4: Write `client.go`**

```go
package turbobulk

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// Client is a TurboBulk API client. It is safe for concurrent use.
type Client struct {
	// BaseURL is the NetBox base URL with any trailing slash removed.
	BaseURL string
	// Token is the API token used to authenticate.
	Token string

	httpClient *http.Client
	progress   func(Progress)
}

// New constructs a Client. The base URL and token come from WithBaseURL and
// WithToken, falling back to the NETBOX_URL and NETBOX_TOKEN environment
// variables. Both are required; New returns an error if either is missing.
func New(opts ...ClientOption) (*Client, error) {
	var cfg clientConfig
	for _, o := range opts {
		o.applyClient(&cfg)
	}

	baseURL := cfg.baseURL
	if baseURL == "" {
		baseURL = os.Getenv("NETBOX_URL")
	}
	baseURL = strings.TrimRight(baseURL, "/")

	token := cfg.token
	if token == "" {
		token = os.Getenv("NETBOX_TOKEN")
	}

	if baseURL == "" {
		return nil, &ValidationError{Msg: "turbobulk: NetBox URL required (use WithBaseURL or set NETBOX_URL)"}
	}
	if token == "" {
		return nil, &ValidationError{Msg: "turbobulk: API token required (use WithToken or set NETBOX_TOKEN)"}
	}

	hc := cfg.httpClient
	if hc == nil {
		hc = &http.Client{}
	} else {
		clone := *hc
		hc = &clone
	}
	if cfg.insecureSkipVerify {
		tr, _ := hc.Transport.(*http.Transport)
		if tr == nil {
			tr = http.DefaultTransport.(*http.Transport).Clone()
		} else {
			tr = tr.Clone()
		}
		if tr.TLSClientConfig == nil {
			tr.TLSClientConfig = &tls.Config{}
		}
		tr.TLSClientConfig.InsecureSkipVerify = true
		hc.Transport = tr
	}
	// Redirects are followed manually so the Authorization header can be
	// stripped before hitting a presigned cloud-storage URL.
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	return &Client{
		BaseURL:    baseURL,
		Token:      token,
		httpClient: hc,
		progress:   cfg.progress,
	}, nil
}

// apiBase returns the TurboBulk plugin API root.
func (c *Client) apiBase() string {
	return c.BaseURL + "/api/plugins/turbobulk"
}

// authHeader returns the Authorization header value for the configured token.
// v2 tokens (prefix "nbt_") use Bearer; legacy tokens use Token.
func (c *Client) authHeader() string {
	if strings.HasPrefix(c.Token, "nbt_") {
		return "Bearer " + c.Token
	}
	return "Token " + c.Token
}

// newRequest builds an authenticated request.
func (c *Client) newRequest(ctx context.Context, method, rawURL string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, &ConnectionError{Op: "build request", Err: err}
	}
	req.Header.Set("Authorization", c.authHeader())
	return req, nil
}

// do sends a request and converts transport failures into *ConnectionError.
func (c *Client) do(req *http.Request, op string) (*http.Response, error) {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, &ConnectionError{Op: op, Err: err}
	}
	return resp, nil
}

// get issues an authenticated GET and decodes a JSON response into out.
func (c *Client) get(ctx context.Context, rawURL string, params url.Values, out any) error {
	if len(params) > 0 {
		sep := "?"
		if strings.Contains(rawURL, "?") {
			sep = "&"
		}
		rawURL += sep + params.Encode()
	}
	req, err := c.newRequest(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	resp, err := c.do(req, "GET "+rawURL)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if err := c.checkResponse(resp); err != nil {
		return err
	}
	return decodeJSON(resp, out)
}

// postJSON issues an authenticated POST with a JSON body. It returns the
// response so callers can inspect the status code, and does not check for
// errors — export needs to handle 304 before error checking.
func (c *Client) postJSON(ctx context.Context, rawURL string, body map[string]any) (*http.Response, error) {
	buf, err := json.Marshal(body)
	if err != nil {
		return nil, &ValidationError{Msg: fmt.Sprintf("turbobulk: encoding request body: %v", err)}
	}
	req, err := c.newRequest(ctx, http.MethodPost, rawURL, bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	return c.do(req, "POST "+rawURL)
}

// postMultipart issues an authenticated multipart/form-data POST, streaming the
// file at dataPath under the "file" key alongside the supplied form fields.
func (c *Client) postMultipart(ctx context.Context, rawURL string, form url.Values, dataPath string) (*http.Response, error) {
	f, err := os.Open(dataPath)
	if err != nil {
		return nil, &ValidationError{Msg: fmt.Sprintf("turbobulk: data file not found: %s", dataPath)}
	}

	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)

	go func() {
		defer f.Close()
		// Repeated keys are preserved: url.Values maps a key to a slice and
		// every element becomes its own form field.
		for key, vals := range form {
			for _, v := range vals {
				if err := mw.WriteField(key, v); err != nil {
					pw.CloseWithError(err)
					return
				}
			}
		}
		part, err := createFilePart(mw, filepath.Base(dataPath))
		if err != nil {
			pw.CloseWithError(err)
			return
		}
		if _, err := io.Copy(part, f); err != nil {
			pw.CloseWithError(err)
			return
		}
		pw.CloseWithError(mw.Close())
	}()

	req, err := c.newRequest(ctx, http.MethodPost, rawURL, pr)
	if err != nil {
		pr.Close()
		return nil, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	return c.do(req, "POST "+rawURL)
}

// createFilePart writes the file part header with an explicit content type,
// matching the Python client's application/octet-stream.
func createFilePart(mw *multipart.Writer, filename string) (io.Writer, error) {
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition",
		fmt.Sprintf(`form-data; name="file"; filename=%q`, filename))
	h.Set("Content-Type", "application/octet-stream")
	return mw.CreatePart(h)
}

// checkResponse converts a non-2xx response into the appropriate error type.
// It mirrors the Python client's _raise_for_status.
func (c *Client) checkResponse(resp *http.Response) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		detail := extractDetail(body)

		// A disabled-writes 403 is a configuration problem, not an auth
		// failure, and must not be reported as *AuthError.
		if strings.Contains(strings.ToLower(detail), "write operations are disabled") {
			return &HTTPError{StatusCode: resp.StatusCode, Status: resp.Status, Body: body}
		}

		hint := ""
		if !strings.HasPrefix(c.Token, "nbt_") {
			hint = "Hint: your token does not start with 'nbt_'. If you created a v2 token " +
				"(default in NetBox 4.5+), you must use the full token value in the format: " +
				"nbt_<key>.<plaintext>. See: https://github.com/netboxlabs/netbox-turbobulk-public#authentication"
		}
		return &AuthError{StatusCode: resp.StatusCode, Detail: detail, Hint: hint}
	}

	return &HTTPError{StatusCode: resp.StatusCode, Status: resp.Status, Body: body}
}

// extractDetail pulls the "detail" field out of an error body, returning an
// empty string when the body is not JSON or has no such field.
func extractDetail(body []byte) string {
	var payload struct {
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return ""
	}
	return payload.Detail
}

// decodeJSON decodes a response body into out, treating an empty body as a
// no-op.
func decodeJSON(resp *http.Response, out any) error {
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return &ConnectionError{Op: "read response body", Err: err}
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return &ValidationError{Msg: fmt.Sprintf("turbobulk: decoding response: %v", err)}
	}
	return nil
}
```

- [ ] **Step 5: Run tests to verify they pass**

The tests reach `c.get` directly through the `probe` helper, so this task needs no public API method and leaves no scaffolding behind.

Run: `go test ./... -v`
Expected: PASS, all tests from Tasks 1-4.

- [ ] **Step 6: Verify formatting, vet, and zero dependencies**

Run:
```bash
gofmt -l . && go vet ./... && go mod tidy && git diff --exit-code go.mod
```
Expected: no output, and `go.mod` unchanged — confirming the root module still has no dependencies.

- [ ] **Step 7: Commit**

```bash
git add client.go client_test.go internal/testutil/server.go
git commit -m "feat: add client construction, transport, and error mapping"
```

---

### Task 5: Models, ModelSchema, Template

**Files:**
- Create: `models.go`, `models_test.go`

**Interfaces:**
- Consumes: `c.get`, `c.apiBase` (Task 4); `ModelInfo`, `ModelSchema`, `SchemaField` (Task 2); `TemplateOption`, `request` (Task 3).
- Produces: `Models(ctx) ([]ModelInfo, error)`, `ModelSchema(ctx, model string) (*ModelSchema, error)`, `Template(ctx, model string, opts ...TemplateOption) (map[string]any, error)`.

**Ports:** `$PY/src/turbobulk_client/client.py:93-177`.

**Naming collision:** the method `ModelSchema` and the type `ModelSchema` cannot coexist on the same package if the method is on `*Client` — actually they can, because methods live in the `Client` namespace, not the package namespace. `func (c *Client) ModelSchema(...) (*ModelSchema, error)` compiles. Do not rename either.

The `Template` rules, ported from `client.py:136-177`, in this exact order per field:

1. Skip the field if `primary_key` is true.
2. If `foreign_key` is non-empty and the name does not already end in `_id`, append `_id`.
3. Skip the field if `nullable` is true AND `default` is non-nil AND `WithOptionalFields` was not passed.
4. Value: if `default` is non-nil use it. Otherwise, by substring match on the type name — `Char` or `Text` → `""`; `Int` or `BigInt` → `0`; `Bool` → `false`; `JSON` → `map[string]any{}`; `Decimal` or `Float` → `0.0`; otherwise `nil`.

Substring matching order matters: check `Char`/`Text` before `Int`, because no NetBox type name contains both. Match Python's `if/elif` chain order exactly.

- [ ] **Step 1: Write the failing test `models_test.go`**

```go
package turbobulk

import (
	"context"
	"net/http"
	"testing"

	"github.com/netboxlabs/turbobulk/internal/testutil"
)

const siteSchemaJSON = `{
	"app_label": "dcim",
	"model_name": "site",
	"fields": [
		{"name":"id","type":"AutoField","primary_key":true,"nullable":false,"default":null},
		{"name":"name","type":"CharField","primary_key":false,"nullable":false,"default":null},
		{"name":"slug","type":"SlugField","primary_key":false,"nullable":false,"default":null},
		{"name":"status","type":"CharField","primary_key":false,"nullable":false,"default":"active"},
		{"name":"description","type":"TextField","primary_key":false,"nullable":true,"default":""}
	]
}`

func schemaServer(t *testing.T, body string) *Client {
	t.Helper()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(body))
	})
	return mustClient(t, srv.URL, "nbt_k.v")
}

func TestTemplateReturnsRequiredFieldsOnly(t *testing.T) {
	c := schemaServer(t, siteSchemaJSON)

	tmpl, err := c.Template(context.Background(), "dcim.site")
	if err != nil {
		t.Fatalf("Template: %v", err)
	}
	for _, want := range []string{"name", "slug"} {
		if _, ok := tmpl[want]; !ok {
			t.Errorf("template missing required field %q", want)
		}
	}
	if _, ok := tmpl["id"]; ok {
		t.Error("template includes the primary key")
	}
	if _, ok := tmpl["description"]; ok {
		t.Error("template includes a nullable field with a default")
	}
	// status is non-nullable with a default, so rule 3 does not skip it.
	if got := tmpl["status"]; got != "active" {
		t.Errorf("template[status] = %v, want active", got)
	}
}

func TestTemplateWithOptionalFields(t *testing.T) {
	c := schemaServer(t, siteSchemaJSON)

	tmpl, err := c.Template(context.Background(), "dcim.site", WithOptionalFields())
	if err != nil {
		t.Fatalf("Template: %v", err)
	}
	if _, ok := tmpl["description"]; !ok {
		t.Error("template missing description with WithOptionalFields")
	}
	if _, ok := tmpl["id"]; ok {
		t.Error("template includes the primary key even with WithOptionalFields")
	}
}

func TestTemplateForeignKeyGetsIDSuffix(t *testing.T) {
	c := schemaServer(t, `{"fields":[
		{"name":"id","type":"AutoField","primary_key":true,"nullable":false,"default":null},
		{"name":"site","type":"ForeignKey","primary_key":false,"nullable":false,"default":null,"foreign_key":"dcim.site"},
		{"name":"tenant_id","type":"ForeignKey","primary_key":false,"nullable":false,"default":null,"foreign_key":"tenancy.tenant"}
	]}`)

	tmpl, err := c.Template(context.Background(), "dcim.device")
	if err != nil {
		t.Fatalf("Template: %v", err)
	}
	if _, ok := tmpl["site_id"]; !ok {
		t.Error("FK field site was not renamed to site_id")
	}
	if _, ok := tmpl["site"]; ok {
		t.Error("FK field kept its unsuffixed name")
	}
	if _, ok := tmpl["tenant_id"]; !ok {
		t.Error("already-suffixed FK tenant_id was lost")
	}
	if _, ok := tmpl["tenant_id_id"]; ok {
		t.Error("already-suffixed FK was double-suffixed")
	}
}

func TestTemplateDefaultsByFieldType(t *testing.T) {
	c := schemaServer(t, `{"fields":[
		{"name":"name","type":"CharField","primary_key":false,"nullable":false,"default":null},
		{"name":"notes","type":"TextField","primary_key":false,"nullable":false,"default":null},
		{"name":"count","type":"IntegerField","primary_key":false,"nullable":false,"default":null},
		{"name":"big","type":"BigIntegerField","primary_key":false,"nullable":false,"default":null},
		{"name":"active","type":"BooleanField","primary_key":false,"nullable":false,"default":null},
		{"name":"data","type":"JSONField","primary_key":false,"nullable":false,"default":null},
		{"name":"rate","type":"DecimalField","primary_key":false,"nullable":false,"default":null},
		{"name":"score","type":"FloatField","primary_key":false,"nullable":false,"default":null},
		{"name":"when","type":"DateTimeField","primary_key":false,"nullable":false,"default":null}
	]}`)

	tmpl, err := c.Template(context.Background(), "test.model")
	if err != nil {
		t.Fatalf("Template: %v", err)
	}

	checks := []struct {
		field string
		want  any
	}{
		{"name", ""},
		{"notes", ""},
		{"count", 0},
		{"big", 0},
		{"active", false},
		{"rate", 0.0},
		{"score", 0.0},
		{"when", nil},
	}
	for _, ch := range checks {
		if got := tmpl[ch.field]; got != ch.want {
			t.Errorf("template[%q] = %#v, want %#v", ch.field, got, ch.want)
		}
	}
	m, ok := tmpl["data"].(map[string]any)
	if !ok || len(m) != 0 {
		t.Errorf("template[data] = %#v, want empty map[string]any", tmpl["data"])
	}
}

func TestModelsHitsCorrectPath(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`[{"app_label":"dcim","model_name":"site","full_name":"dcim.site","db_table":"dcim_site","extra":1}]`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.Models(context.Background())
	if err != nil {
		t.Fatalf("Models: %v", err)
	}
	if p := srv.Last(t).Path; p != "/api/plugins/turbobulk/models/" {
		t.Errorf("path = %q", p)
	}
	if len(got) != 1 || got[0].ModelName != "site" {
		t.Fatalf("Models = %+v", got)
	}
	if _, ok := got[0].Raw["extra"]; !ok {
		t.Error("Raw did not retain the unmodeled field")
	}
}

func TestModelSchemaHitsCorrectPath(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(siteSchemaJSON))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.ModelSchema(context.Background(), "dcim.site")
	if err != nil {
		t.Fatalf("ModelSchema: %v", err)
	}
	if p := srv.Last(t).Path; p != "/api/plugins/turbobulk/models/dcim.site/" {
		t.Errorf("path = %q", p)
	}
	if len(got.Fields) != 5 {
		t.Errorf("len(Fields) = %d, want 5", len(got.Fields))
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./... -run TestTemplate -v`
Expected: FAIL — `c.Template undefined`.

- [ ] **Step 3: Write `models.go`**

```go
package turbobulk

import (
	"context"
	"strings"
)

// Models lists the models TurboBulk can operate on.
func (c *Client) Models(ctx context.Context) ([]ModelInfo, error) {
	var out []ModelInfo
	if err := c.get(ctx, c.apiBase()+"/models/", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// ModelSchema returns the field-level schema for a single model, identified as
// "app_label.model_name" — for example "dcim.device".
func (c *Client) ModelSchema(ctx context.Context, model string) (*ModelSchema, error) {
	var out ModelSchema
	if err := c.get(ctx, c.apiBase()+"/models/"+model+"/", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Template builds a starter row for a model, mapping field names to zero or
// default values. Foreign-key fields carry the _id suffix TurboBulk requires.
// By default only required fields are included; WithOptionalFields adds
// nullable fields that have defaults.
func (c *Client) Template(ctx context.Context, model string, opts ...TemplateOption) (map[string]any, error) {
	r := newRequest()
	for _, o := range opts {
		o.applyTemplate(r)
	}

	schema, err := c.ModelSchema(ctx, model)
	if err != nil {
		return nil, err
	}

	tmpl := make(map[string]any, len(schema.Fields))
	for _, f := range schema.Fields {
		if f.PrimaryKey {
			continue
		}

		name := f.Name
		if f.ForeignKey != "" && !strings.HasSuffix(name, "_id") {
			name += "_id"
		}

		if f.Nullable && f.Default != nil && !r.includeOptional {
			continue
		}

		tmpl[name] = templateValue(f)
	}
	return tmpl, nil
}

// templateValue picks a starter value for a field: its declared default when
// there is one, otherwise a zero value chosen by substring match on the
// Django field type name.
func templateValue(f SchemaField) any {
	if f.Default != nil {
		return f.Default
	}
	switch t := f.Type; {
	case strings.Contains(t, "Char"), strings.Contains(t, "Text"):
		return ""
	case strings.Contains(t, "Int"), strings.Contains(t, "BigInt"):
		return 0
	case strings.Contains(t, "Bool"):
		return false
	case strings.Contains(t, "JSON"):
		return map[string]any{}
	case strings.Contains(t, "Decimal"), strings.Contains(t, "Float"):
		return 0.0
	default:
		return nil
	}
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./... -v`
Expected: PASS, all tests from Tasks 1-5.

- [ ] **Step 5: Verify and commit**

```bash
gofmt -l . && go vet ./...
git add models.go models_test.go
git commit -m "feat: add Models, ModelSchema, and Template"
```

---

### Task 6: Job status, polling, and progress reporting

**Files:**
- Create: `jobs.go`, `jobs_test.go`
- Modify: `options.go` — move the `Progress` struct out to `jobs.go`

**Interfaces:**
- Consumes: `c.get`, `c.apiBase` (Task 4); `JobResult` (Task 2); `WaitOption`, `request` (Task 3).
- Produces: `JobStatus(ctx, jobID string) (*JobResult, error)`, `WaitForJob(ctx, jobID string, opts ...WaitOption) (*JobResult, error)`, the `Progress` struct, and `LogProgress(w io.Writer) func(Progress)`. Tasks 7 and 8 call `WaitForJob`.

**Ports:** `$PY/src/turbobulk_client/client.py:675-724`.

`WaitForJob` is newly exported — Python's `_wait_for_job` was private, but `$PY/examples/11_event_streams.py:96` calls a public `wait_for_job` that does not exist. See the spec's fourth decision.

Terminal-status rules from `client.py:713-722`: `completed` returns the result; `errored` or `failed` returns `*JobFailedError` with the message from `data.error` (falling back to `"Unknown error"`); anything else keeps polling.

`LogProgress` must reproduce the Python output format from `client.py:710` and `:717` exactly:

```
[12.3s] insert dcim.site: running
Completed: 1000 rows in 14.5s
```

- [ ] **Step 1: Write the failing test `jobs_test.go`**

```go
package turbobulk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/netboxlabs/turbobulk/internal/testutil"
)

func TestJobStatusHitsCorrectPath(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"job_id":"abc-123","status":"completed"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.JobStatus(context.Background(), "abc-123")
	if err != nil {
		t.Fatalf("JobStatus: %v", err)
	}
	if p := srv.Last(t).Path; p != "/api/plugins/turbobulk/jobs/abc-123/" {
		t.Errorf("path = %q", p)
	}
	if got.Status != "completed" {
		t.Errorf("Status = %q", got.Status)
	}
}

func TestWaitForJobPollsUntilCompleted(t *testing.T) {
	var calls atomic.Int32
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
		case 2:
			w.Write([]byte(`{"job_id":"j1","status":"running"}`))
		default:
			w.Write([]byte(`{"job_id":"j1","status":"completed","duration_seconds":2.5,"data":{"rows_affected":42}}`))
		}
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.WaitForJob(context.Background(), "j1", WithPollInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("WaitForJob: %v", err)
	}
	if got.Status != "completed" {
		t.Errorf("Status = %q", got.Status)
	}
	if got.Data.RowsAffected != 42 {
		t.Errorf("RowsAffected = %d", got.Data.RowsAffected)
	}
	if calls.Load() < 3 {
		t.Errorf("polled %d times, want at least 3", calls.Load())
	}
}

func TestWaitForJobReportsProgressOnStatusChangeOnly(t *testing.T) {
	var calls atomic.Int32
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 4 {
			w.Write([]byte(`{"job_id":"j1","status":"running"}`))
			return
		}
		w.Write([]byte(`{"job_id":"j1","status":"completed"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	var seen []string
	_, err := c.WaitForJob(context.Background(), "j1",
		WithPollInterval(time.Millisecond),
		WithProgress(func(p Progress) { seen = append(seen, p.Status) }),
	)
	if err != nil {
		t.Fatalf("WaitForJob: %v", err)
	}
	// "running" is reported once despite three polls, then "completed".
	want := []string{"running", "completed"}
	if len(seen) != len(want) {
		t.Fatalf("progress statuses = %v, want %v", seen, want)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Errorf("progress[%d] = %q, want %q", i, seen[i], want[i])
		}
	}
}

func TestWaitForJobTerminalErrorStatuses(t *testing.T) {
	for _, status := range []string{"errored", "failed"} {
		t.Run(status, func(t *testing.T) {
			body := fmt.Sprintf(`{"job_id":"j1","status":%q,"data":{"error":{"message":"FK violation"}}}`, status)
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				w.Write([]byte(body))
			})
			c := mustClient(t, srv.URL, "nbt_k.v")

			_, err := c.WaitForJob(context.Background(), "j1", WithPollInterval(time.Millisecond))
			var jf *JobFailedError
			if !errors.As(err, &jf) {
				t.Fatalf("error is %T, want *JobFailedError: %v", err, err)
			}
			if jf.Result == nil || jf.Result.JobID != "j1" {
				t.Error("JobFailedError did not carry the job result")
			}
			if !strings.Contains(jf.Error(), "FK violation") {
				t.Errorf("error = %q, want the server message", jf.Error())
			}
		})
	}
}

func TestWaitForJobRespectsPollTimeout(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"job_id":"j1","status":"running"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.WaitForJob(context.Background(), "j1",
		WithPollInterval(time.Millisecond),
		WithPollTimeout(20*time.Millisecond),
	)
	if err == nil {
		t.Fatal("WaitForJob returned nil, want a timeout error")
	}
	if !errors.Is(err, ErrTurboBulk) {
		t.Errorf("error does not unwrap to ErrTurboBulk: %v", err)
	}
	if !strings.Contains(err.Error(), "timed out") {
		t.Errorf("error = %q, want it to mention a timeout", err)
	}
}

func TestWaitForJobRespectsContextCancellation(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"job_id":"j1","status":"running"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err := c.WaitForJob(ctx, "j1", WithPollInterval(time.Millisecond), WithPollTimeout(time.Hour))
	if err == nil {
		t.Fatal("WaitForJob returned nil, want a cancellation error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error does not unwrap to context.DeadlineExceeded: %v", err)
	}
}

func TestLogProgressOutputFormat(t *testing.T) {
	var buf bytes.Buffer
	fn := LogProgress(&buf)

	fn(Progress{Operation: "insert dcim.site", Status: "running", Elapsed: 12300 * time.Millisecond})

	dur := 14.5
	fn(Progress{
		Operation: "insert dcim.site",
		Status:    "completed",
		Elapsed:   14500 * time.Millisecond,
		Result: &JobResult{
			Status:          "completed",
			DurationSeconds: &dur,
			Data:            &JobData{RowsAffected: 1000},
		},
	})

	got := buf.String()
	for _, want := range []string{
		"[12.3s] insert dcim.site: running\n",
		"Completed: 1000 rows in 14.5s\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output = %q, missing %q", got, want)
		}
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./... -run TestWaitForJob -v`
Expected: FAIL — `c.WaitForJob undefined`.

- [ ] **Step 3: Move `Progress` from `options.go` to `jobs.go`, then write `jobs.go`**

```go
package turbobulk

import (
	"context"
	"fmt"
	"io"
	"time"
)

// Progress reports a job status change to a callback installed by WithProgress.
type Progress struct {
	// Operation is a human-readable label such as "insert dcim.site".
	Operation string
	JobID     string
	Status    string
	Elapsed   time.Duration
	// Result is set only on the terminal event.
	Result *JobResult
}

// LogProgress returns a progress callback that writes human-readable lines to
// w, reproducing the output the Python client printed when verbose was set.
func LogProgress(w io.Writer) func(Progress) {
	return func(p Progress) {
		fmt.Fprintf(w, "[%.1fs] %s: %s\n", p.Elapsed.Seconds(), p.Operation, p.Status)
		if p.Result == nil || p.Status != "completed" {
			return
		}
		rows := "N/A"
		if p.Result.Data != nil {
			rows = fmt.Sprintf("%d", p.Result.Data.RowsAffected)
		}
		duration := "N/A"
		if p.Result.DurationSeconds != nil {
			duration = trimFloat(*p.Result.DurationSeconds)
		}
		fmt.Fprintf(w, "Completed: %s rows in %ss\n", rows, duration)
	}
}

// trimFloat formats a float without trailing zeros, so 14.5 prints as "14.5"
// and 3.0 prints as "3".
func trimFloat(f float64) string {
	return fmt.Sprintf("%g", f)
}

// JobStatus returns the current status of a bulk operation job.
func (c *Client) JobStatus(ctx context.Context, jobID string) (*JobResult, error) {
	var out JobResult
	if err := c.get(ctx, c.apiBase()+"/jobs/"+jobID+"/", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// WaitForJob polls a job until it reaches a terminal state. A job that ends in
// the errored or failed state returns *JobFailedError carrying the full result.
//
// Polling stops at the earlier of the poll timeout (one hour by default, see
// WithPollTimeout) and the context's deadline.
func (c *Client) WaitForJob(ctx context.Context, jobID string, opts ...WaitOption) (*JobResult, error) {
	r := newRequest()
	r.progress = c.progress
	for _, o := range opts {
		o.applyWait(r)
	}
	return c.waitForJob(ctx, jobID, r)
}

// waitForJob is the shared polling loop used by WaitForJob, Load, Delete, and
// Export. It takes an already-populated request so callers do not re-apply
// options.
func (c *Client) waitForJob(ctx context.Context, jobID string, r *request) (*JobResult, error) {
	operation := r.operationLabel
	if operation == "" {
		operation = "operation"
	}

	start := time.Now()
	deadline := start.Add(r.pollTimeout)
	lastStatus := ""

	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	for {
		if time.Now().After(deadline) {
			return nil, &ConnectionError{
				Op:  fmt.Sprintf("job %s timed out after %s", jobID, r.pollTimeout),
				Err: context.DeadlineExceeded,
			}
		}

		result, err := c.JobStatus(ctx, jobID)
		if err != nil {
			return nil, err
		}

		elapsed := time.Since(start)
		if r.progress != nil && result.Status != lastStatus {
			r.progress(Progress{
				Operation: operation,
				JobID:     jobID,
				Status:    result.Status,
				Elapsed:   elapsed,
				Result:    result,
			})
			lastStatus = result.Status
		}

		switch result.Status {
		case "completed":
			return result, nil
		case "errored", "failed":
			msg := "Unknown error"
			if result.Data != nil && result.Data.Error != nil && result.Data.Error.Message != "" {
				msg = result.Data.Error.Message
			} else if result.Error != "" {
				msg = result.Error
			}
			return nil, &JobFailedError{Msg: "turbobulk: job failed: " + msg, Result: result}
		}

		select {
		case <-ctx.Done():
			return nil, &ConnectionError{Op: "polling job " + jobID, Err: ctx.Err()}
		case <-ticker.C:
		}
	}
}
```

Note the progress callback fires on the terminal poll too, so `LogProgress` sees `Result` set and can print the summary line. That matches Python, which printed both the status line and the "Completed:" line.

- [ ] **Step 4: Remove the `Progress` declaration from `options.go`**

It now lives in `jobs.go`. `options.go` still references the type, which is fine — same package.

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test ./... -v`
Expected: PASS, all tests from Tasks 1-6.

- [ ] **Step 6: Verify and commit**

```bash
gofmt -l . && go vet ./...
git add jobs.go jobs_test.go options.go
git commit -m "feat: add job status polling with progress callbacks"
```

---

### Task 7: Load, Validate, Delete

**Files:**
- Create: `load.go`, `load_test.go`

**Interfaces:**
- Consumes: `c.postMultipart`, `c.checkResponse` (Task 4); `c.waitForJob` (Task 6); `LoadOption`, `DeleteOption`, `request` (Task 3).
- Produces: `Load(ctx, model, dataPath string, opts ...LoadOption) (*JobResult, error)`, `Validate(...)` with the same signature, `Delete(ctx, model, dataPath string, opts ...DeleteOption) (*JobResult, error)`.

**Ports:** `$PY/src/turbobulk_client/client.py:179-420`.

**Defaults that must be sent even when no option sets them** (from `client.py:286-291` and `:380-384`):
- Load: `model`, `mode=insert`, `validation_mode=auto`, `create_changelogs=true`.
- Delete: `model`, `cascade_nullable_fks=true`, `create_changelogs=true`.

Set these on the `request` before applying options, so an option overrides the default rather than appending a duplicate. Use `form.Set`, not `form.Add`.

**Operation labels** (from `client.py:330` and `:413`): `"{mode} {model}"`, or `"dry-run {mode} {model}"` when dry-run is set. For delete: `"delete {model}"` / `"dry-run delete {model}"`.

- [ ] **Step 1: Write the failing test `load_test.go`**

```go
package turbobulk

import (
	"context"
	"errors"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/netboxlabs/turbobulk/internal/testutil"
)

// parseMultipart decodes a recorded multipart body into repeated form values
// and the uploaded file's name and contents.
func parseMultipart(t *testing.T, rec testutil.Recorded) (map[string][]string, string, []byte) {
	t.Helper()
	_, params, err := mime.ParseMediaType(rec.Header.Get("Content-Type"))
	if err != nil {
		t.Fatalf("parse Content-Type: %v", err)
	}
	mr := multipart.NewReader(strings.NewReader(string(rec.Body)), params["boundary"])
	form, err := mr.ReadForm(1 << 20)
	if err != nil {
		t.Fatalf("read multipart form: %v", err)
	}
	fields := map[string][]string{}
	for k, v := range form.Value {
		fields[k] = v
	}
	var name string
	var content []byte
	if fhs := form.File["file"]; len(fhs) > 0 {
		name = fhs[0].Filename
		f, err := fhs[0].Open()
		if err != nil {
			t.Fatalf("open uploaded file: %v", err)
		}
		defer f.Close()
		buf := make([]byte, fhs[0].Size)
		if _, err := f.Read(buf); err != nil && fhs[0].Size > 0 {
			t.Fatalf("read uploaded file: %v", err)
		}
		content = buf
	}
	return fields, name, content
}

func writeTempData(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp data: %v", err)
	}
	return p
}

// jobServer answers the submit endpoint with a job id and the status endpoint
// with a completed job.
func jobServer(t *testing.T) (*testutil.Server, *Client) {
	t.Helper()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/jobs/") {
			w.Write([]byte(`{"job_id":"j1","status":"completed","data":{"rows_affected":3}}`))
			return
		}
		w.WriteHeader(http.StatusAccepted)
		w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
	})
	return srv, mustClient(t, srv.URL, "nbt_k.v")
}

func TestLoadSendsDefaultFormFields(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "sites.jsonl", `{"name":"s1"}`+"\n")

	if _, err := c.Load(context.Background(), "dcim.site", path, WithPollInterval(time.Millisecond)); err != nil {
		t.Fatalf("Load: %v", err)
	}

	fields, filename, content := parseMultipart(t, srv.Requests()[0])
	want := map[string]string{
		"model":             "dcim.site",
		"mode":              "insert",
		"validation_mode":   "auto",
		"create_changelogs": "true",
	}
	for k, v := range want {
		if got := fields[k]; len(got) != 1 || got[0] != v {
			t.Errorf("form[%q] = %v, want [%q]", k, got, v)
		}
	}
	if _, ok := fields["dry_run"]; ok {
		t.Error("dry_run present when not requested")
	}
	if _, ok := fields["apply_save_hooks"]; ok {
		t.Error("apply_save_hooks present when not requested")
	}
	if filename != "sites.jsonl" {
		t.Errorf("uploaded filename = %q, want sites.jsonl", filename)
	}
	if string(content) != `{"name":"s1"}`+"\n" {
		t.Errorf("uploaded content = %q", content)
	}
}

func TestLoadPostsToLoadEndpoint(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	if _, err := c.Load(context.Background(), "dcim.site", path, WithPollInterval(time.Millisecond)); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if p := srv.Requests()[0].Path; p != "/api/plugins/turbobulk/load/" {
		t.Errorf("path = %q", p)
	}
}

func TestLoadConflictFieldsAreRepeatedOnTheWire(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	_, err := c.Load(context.Background(), "dcim.device", path,
		WithMode("upsert"),
		WithConflictFields("name", "site_id"),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	got := fields["conflict_fields"]
	if len(got) != 2 || got[0] != "name" || got[1] != "site_id" {
		t.Fatalf("conflict_fields = %v, want [name site_id] as separate entries", got)
	}
	for _, v := range got {
		if strings.Contains(v, ",") {
			t.Errorf("conflict_fields entry %q is comma-joined", v)
		}
	}
}

func TestLoadConflictConstraint(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	_, err := c.Load(context.Background(), "dcim.device", path,
		WithMode("upsert"),
		WithConflictConstraint("dcim_device_unique_name_site"),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	if got := fields["conflict_constraint"]; len(got) != 1 || got[0] != "dcim_device_unique_name_site" {
		t.Errorf("conflict_constraint = %v", got)
	}
}

func TestLoadApplySaveHooks(t *testing.T) {
	cases := []struct {
		name string
		opts []LoadOption
		want string // "" means the field must be absent
	}{
		{"true", []LoadOption{WithApplySaveHooks(true)}, "true"},
		{"false", []LoadOption{WithApplySaveHooks(false)}, "false"},
		{"omitted", nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, c := jobServer(t)
			path := writeTempData(t, "d.jsonl", "{}\n")

			opts := append(tc.opts, WithPollInterval(time.Millisecond))
			if _, err := c.Load(context.Background(), "dcim.device", path, opts...); err != nil {
				t.Fatalf("Load: %v", err)
			}
			fields, _, _ := parseMultipart(t, srv.Requests()[0])
			got, present := fields["apply_save_hooks"]
			if tc.want == "" {
				if present {
					t.Errorf("apply_save_hooks = %v, want absent", got)
				}
				return
			}
			if !present || got[0] != tc.want {
				t.Errorf("apply_save_hooks = %v, want [%q]", got, tc.want)
			}
		})
	}
}

func TestLoadPostHooksAreJSONEncoded(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	_, err := c.Load(context.Background(), "dcim.device", path,
		WithPostHooks(map[string]bool{"fix_counters": false}),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	got := fields["post_hooks"]
	if len(got) != 1 || !strings.Contains(got[0], `"fix_counters":false`) {
		t.Errorf("post_hooks = %v, want JSON-encoded", got)
	}
}

func TestDeletePostHooksAreJSONEncoded(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "ids.jsonl", `{"id":1}`+"\n")

	_, err := c.Delete(context.Background(), "dcim.device", path,
		WithPostHooks(map[string]bool{"fix_counters": false}),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}
	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	got := fields["post_hooks"]
	if len(got) != 1 || !strings.Contains(got[0], `"fix_counters":false`) {
		t.Errorf("post_hooks = %v, want JSON-encoded on delete too", got)
	}
}

func TestLoadDryRunSetsFieldAndLabel(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	var labels []string
	_, err := c.Load(context.Background(), "dcim.site", path,
		WithDryRun(),
		WithPollInterval(time.Millisecond),
		WithProgress(func(p Progress) { labels = append(labels, p.Operation) }),
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	if got := fields["dry_run"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("dry_run = %v, want [true]", got)
	}
	if len(labels) == 0 || !strings.Contains(labels[0], "dry-run") {
		t.Errorf("operation label = %v, want it to contain \"dry-run\"", labels)
	}
}

func TestValidateForcesDryRun(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	_, err := c.Validate(context.Background(), "dcim.device", path,
		WithMode("upsert"),
		WithConflictFields("name", "site"),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}

	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	if got := fields["dry_run"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("dry_run = %v, want [true]", got)
	}
	if got := fields["mode"]; len(got) != 1 || got[0] != "upsert" {
		t.Errorf("mode = %v, want [upsert] — options must reach the request", got)
	}
	if got := fields["conflict_fields"]; len(got) != 2 {
		t.Errorf("conflict_fields = %v, want 2 entries", got)
	}
}

func TestDeleteSendsDefaultsAndKeyFields(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "ids.jsonl", `{"id":1}`+"\n")

	_, err := c.Delete(context.Background(), "dcim.device", path,
		WithKeyFields("name", "site_id"),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if p := srv.Requests()[0].Path; p != "/api/plugins/turbobulk/delete/" {
		t.Errorf("path = %q", p)
	}
	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	if got := fields["cascade_nullable_fks"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("cascade_nullable_fks = %v, want [true]", got)
	}
	if got := fields["create_changelogs"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("create_changelogs = %v, want [true]", got)
	}
	if got := fields["key_fields"]; len(got) != 2 {
		t.Fatalf("key_fields = %v, want 2 separate entries", got)
	}
	if _, ok := fields["dry_run"]; ok {
		t.Error("dry_run present when not requested")
	}
}

func TestDeleteDryRun(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "ids.jsonl", `{"id":1}`+"\n")

	if _, err := c.Delete(context.Background(), "dcim.site", path, WithDryRun(), WithPollInterval(time.Millisecond)); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	if got := fields["dry_run"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("dry_run = %v, want [true]", got)
	}
}

func TestLoadWithNoWaitSkipsPolling(t *testing.T) {
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	got, err := c.Load(context.Background(), "dcim.site", path, WithNoWait())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.Status != "pending" {
		t.Errorf("Status = %q, want the unpolled submit response", got.Status)
	}
	if n := len(srv.Requests()); n != 1 {
		t.Errorf("made %d requests, want 1 (no polling)", n)
	}
}

func TestLoadMissingFileFails(t *testing.T) {
	_, c := jobServer(t)

	_, err := c.Load(context.Background(), "dcim.site", "/nonexistent/path.jsonl")
	if err == nil {
		t.Fatal("Load succeeded with a missing file")
	}
	if !errors.Is(err, ErrTurboBulk) {
		t.Errorf("error does not unwrap to ErrTurboBulk: %v", err)
	}
	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("error = %q, want it to mention the missing file", err)
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./... -run TestLoad -v`
Expected: FAIL — `c.Load undefined`.

- [ ] **Step 3: Write `load.go`**

```go
package turbobulk

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
)

// Load submits a bulk insert or upsert job for the data file at dataPath,
// which may be JSONL, gzipped JSONL, or Parquet — the server detects the
// format. By default it polls until the job completes; see WithNoWait.
func (c *Client) Load(ctx context.Context, model, dataPath string, opts ...LoadOption) (*JobResult, error) {
	r := newRequest()
	r.progress = c.progress
	r.form.Set("model", model)
	r.form.Set("mode", "insert")
	r.form.Set("validation_mode", "auto")
	r.form.Set("create_changelogs", "true")
	for _, o := range opts {
		o.applyLoad(r)
	}

	verb := r.form.Get("mode")
	if r.form.Get("dry_run") == "true" {
		verb = "dry-run " + verb
	}
	r.operationLabel = verb + " " + model

	return c.submitFileJob(ctx, c.apiBase()+"/load/", dataPath, r)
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

	verb := "delete"
	if r.form.Get("dry_run") == "true" {
		verb = "dry-run delete"
	}
	r.operationLabel = verb + " " + model

	return c.submitFileJob(ctx, c.apiBase()+"/delete/", dataPath, r)
}

// submitFileJob uploads dataPath to endpoint and, unless WithNoWait was set,
// polls the resulting job to completion.
func (c *Client) submitFileJob(ctx context.Context, endpoint, dataPath string, r *request) (*JobResult, error) {
	if _, err := os.Stat(dataPath); err != nil {
		return nil, &ValidationError{Msg: "turbobulk: data file not found: " + dataPath}
	}

	// Encoded here rather than in the option so Load and Delete share one path.
	if r.postHooks != nil {
		encoded, err := json.Marshal(r.postHooks)
		if err != nil {
			return nil, &ValidationError{Msg: fmt.Sprintf("turbobulk: encoding post_hooks: %v", err)}
		}
		r.form.Set("post_hooks", string(encoded))
	}

	resp, err := c.postMultipart(ctx, endpoint, r.form, dataPath)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if err := c.checkResponse(resp); err != nil {
		return nil, err
	}

	var submitted JobResult
	if err := decodeJSON(resp, &submitted); err != nil {
		return nil, err
	}

	if !r.wait || submitted.JobID == "" {
		return &submitted, nil
	}
	return c.waitForJob(ctx, submitted.JobID, r)
}
```

Note `Validate` appends `WithDryRun()` last, so it wins even if a caller passed conflicting options. `WithDryRun` uses `form.Set`, making the override idempotent.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./... -v`
Expected: PASS, all tests from Tasks 1-7.

- [ ] **Step 5: Verify and commit**

```bash
gofmt -l . && go vet ./...
git add load.go load_test.go
git commit -m "feat: add Load, Validate, and Delete with multipart upload"
```

---

### Task 8: Export, cache checking, and file download

**Files:**
- Create: `export.go`, `export_test.go`

**Interfaces:**
- Consumes: `c.postJSON`, `c.checkResponse`, `c.newRequest`, `c.do` (Task 4); `c.waitForJob` (Task 6); `ExportOption`, `request` (Task 3); `ExportResult` (Task 2).
- Produces: `Export(ctx, model string, opts ...ExportOption) (*ExportResult, error)`, `CheckExportCache(ctx, model string, opts ...ExportOption) (*ExportResult, error)`, and unexported `downloadExportFile`.

**Ports:** `$PY/src/turbobulk_client/client.py:422-673`.

**Control flow, in order** (from `client.py:493-576`):

1. POST JSON to `/export/`. Body defaults: `model`, `format=jsonl`, `include_custom_fields=true`, `include_tags=true`. Options override.
2. HTTP 304 → return `{StatusCode: 304, Cached: true}` and the decoded body if any. Not an error.
3. Any other non-2xx → `checkResponse` error.
4. `check_cache_only` was set → return the decoded result as-is, no download.
5. HTTP 200 with `cached: true` → download from `download_url` if present, set `Path`, return.
6. `WithNoWait` → return the submit response.
7. Otherwise poll the job, then resolve the download URL by precedence: top-level `download_url`, then `data.file_url`, then `{apiBase}/jobs/{job_id}/download/`. Download, set `Path`, set `Cached: false`.

**Download rules** (from `client.py:621-673`):
- A URL starting with `/` gets `BaseURL` prepended.
- Issue the GET with redirects disabled. The client built in Task 4 already sets `CheckRedirect` to `http.ErrUseLastResponse`, so any 3xx comes back as a response.
- On a 3xx with a `Location` header: close that response and re-fetch the location with a **bare** `http.Client` carrying no `Authorization` header. Presigned cloud-storage URLs reject signed requests that also carry one.
- Stream the body to disk with `io.Copy`. Never read the whole file into memory.
- Destination: `WithOutputPath` when set, otherwise a temp file suffixed `.jsonl.gz` for jsonl format or `.parquet` for parquet.

- [ ] **Step 1: Write the failing test `export_test.go`**

```go
package turbobulk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/netboxlabs/turbobulk/internal/testutil"
)

func TestExportSendsJSONBodyWithDefaults(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"cached":false,"data_changed":true}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.Export(context.Background(), "dcim.device", WithCheckCacheOnly())
	if err != nil {
		t.Fatalf("Export: %v", err)
	}

	rec := srv.Last(t)
	if rec.Method != http.MethodPost {
		t.Errorf("method = %q, want POST", rec.Method)
	}
	if ct := rec.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body, &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body["model"] != "dcim.device" {
		t.Errorf("body[model] = %v", body["model"])
	}
	if body["format"] != "jsonl" {
		t.Errorf("body[format] = %v, want jsonl", body["format"])
	}
	if body["include_custom_fields"] != true {
		t.Errorf("body[include_custom_fields] = %v, want true", body["include_custom_fields"])
	}
	if body["include_tags"] != true {
		t.Errorf("body[include_tags] = %v, want true", body["include_tags"])
	}
}

func TestExportHandles304NotModified(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotModified)
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.Export(context.Background(), "dcim.device", WithClientCacheKey("abc"))
	if err != nil {
		t.Fatalf("304 became an error: %v", err)
	}
	if got.StatusCode != http.StatusNotModified {
		t.Errorf("StatusCode = %d, want 304", got.StatusCode)
	}
	if !got.Cached {
		t.Error("Cached = false, want true for a 304")
	}
}

func TestExportCacheHitDownloadsFile(t *testing.T) {
	var srv *testutil.Server
	srv = testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/cache/") {
			w.Write([]byte("cached rows"))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"cached":true,"cache_key":"k1","row_count":7,
			"download_url":"/api/plugins/turbobulk/cache/k1/download/"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "export.jsonl.gz")
	got, err := c.Export(context.Background(), "dcim.device", WithOutputPath(out))
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if !got.Cached || got.RowCount != 7 {
		t.Errorf("Cached=%v RowCount=%d", got.Cached, got.RowCount)
	}
	if got.Path != out {
		t.Errorf("Path = %q, want %q", got.Path, out)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read downloaded file: %v", err)
	}
	if string(data) != "cached rows" {
		t.Errorf("downloaded content = %q", data)
	}
}

func TestExportCacheMissPollsThenDownloads(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/download/"):
			w.Write([]byte("fresh rows"))
		case strings.Contains(r.URL.Path, "/jobs/"):
			w.Write([]byte(`{"job_id":"j1","status":"completed","data":{"rows_affected":5}}`))
		default:
			w.WriteHeader(http.StatusAccepted)
			w.Write([]byte(`{"job_id":"j1","status":"pending","cached":false}`))
		}
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "export.jsonl.gz")
	got, err := c.Export(context.Background(), "dcim.device",
		WithOutputPath(out), WithPollInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if got.Cached {
		t.Error("Cached = true, want false on a cache miss")
	}
	data, _ := os.ReadFile(out)
	if string(data) != "fresh rows" {
		t.Errorf("downloaded content = %q", data)
	}
}

func TestExportDownloadURLPrecedence(t *testing.T) {
	cases := []struct {
		name     string
		jobBody  string
		wantPath string
	}{
		{
			"topLevelDownloadURL",
			`{"job_id":"j1","status":"completed","download_url":"/top/level/","data":{"file_url":"/data/level/"}}`,
			"/top/level/",
		},
		{
			"dataFileURL",
			`{"job_id":"j1","status":"completed","data":{"file_url":"/data/level/"}}`,
			"/data/level/",
		},
		{
			"constructedFallback",
			`{"job_id":"j1","status":"completed","data":{}}`,
			"/api/plugins/turbobulk/jobs/j1/download/",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var downloadPath string
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.Contains(r.URL.Path, "/jobs/") && !strings.HasSuffix(r.URL.Path, "/download/"):
					w.Write([]byte(tc.jobBody))
				case r.URL.Path == "/api/plugins/turbobulk/export/":
					w.WriteHeader(http.StatusAccepted)
					w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
				default:
					downloadPath = r.URL.Path
					w.Write([]byte("x"))
				}
			})
			c := mustClient(t, srv.URL, "nbt_k.v")

			out := filepath.Join(t.TempDir(), "e.jsonl.gz")
			if _, err := c.Export(context.Background(), "dcim.device",
				WithOutputPath(out), WithPollInterval(time.Millisecond)); err != nil {
				t.Fatalf("Export: %v", err)
			}
			if downloadPath != tc.wantPath {
				t.Errorf("downloaded from %q, want %q", downloadPath, tc.wantPath)
			}
		})
	}
}

func TestDownloadFollowsRedirectWithoutAuthHeader(t *testing.T) {
	var presignedAuth string
	var presignedHit bool
	storage := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		presignedHit = true
		presignedAuth = r.Header.Get("Authorization")
		w.Write([]byte("real file data"))
	})

	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, storage.URL+"/bucket/file.jsonl.gz?sig=abc", http.StatusFound)
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	got, err := c.downloadExportFile(context.Background(),
		c.apiBase()+"/jobs/123/download/", out, "jsonl")
	if err != nil {
		t.Fatalf("downloadExportFile: %v", err)
	}

	if !presignedHit {
		t.Fatal("redirect was not followed")
	}
	if presignedAuth != "" {
		t.Errorf("presigned URL received Authorization=%q, want none", presignedAuth)
	}
	data, _ := os.ReadFile(got)
	if string(data) != "real file data" {
		t.Errorf("content = %q", data)
	}
}

func TestDownloadDirect200WritesFile(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("local file bytes"))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	got, err := c.downloadExportFile(context.Background(), srv.URL+"/f", out, "jsonl")
	if err != nil {
		t.Fatalf("downloadExportFile: %v", err)
	}
	data, _ := os.ReadFile(got)
	if string(data) != "local file bytes" {
		t.Errorf("content = %q", data)
	}
}

func TestDownloadRelativeURLPrependsBaseURL(t *testing.T) {
	var gotPath string
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Write([]byte("data"))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	if _, err := c.downloadExportFile(context.Background(),
		"/api/plugins/turbobulk/jobs/123/download/", out, "jsonl"); err != nil {
		t.Fatalf("downloadExportFile: %v", err)
	}
	if gotPath != "/api/plugins/turbobulk/jobs/123/download/" {
		t.Errorf("path = %q; the relative URL was not resolved against BaseURL", gotPath)
	}
}

func TestDownloadErrorPropagates(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"detail":"no such job"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	_, err := c.downloadExportFile(context.Background(), srv.URL+"/missing", out, "jsonl")
	if err == nil {
		t.Fatal("downloadExportFile succeeded on a 404")
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != 404 {
		t.Errorf("error = %v, want *HTTPError with 404", err)
	}
}

func TestDownloadTempFileSuffixByFormat(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("x"))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	for format, suffix := range map[string]string{"jsonl": ".jsonl.gz", "parquet": ".parquet"} {
		got, err := c.downloadExportFile(context.Background(), srv.URL+"/f", "", format)
		if err != nil {
			t.Fatalf("downloadExportFile(%s): %v", format, err)
		}
		defer os.Remove(got)
		if !strings.HasSuffix(got, suffix) {
			t.Errorf("format %s produced %q, want suffix %q", format, got, suffix)
		}
	}
}

func TestCheckExportCacheDoesNotDownload(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"cached":true,"cache_key":"k1","download_url":"/should/not/be/fetched/"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.CheckExportCache(context.Background(), "dcim.device")
	if err != nil {
		t.Fatalf("CheckExportCache: %v", err)
	}
	if got.Path != "" {
		t.Errorf("Path = %q, want empty — CheckExportCache must not download", got.Path)
	}
	if n := len(srv.Requests()); n != 1 {
		t.Errorf("made %d requests, want 1", n)
	}

	var body map[string]any
	json.Unmarshal(srv.Last(t).Body, &body)
	if body["check_cache_only"] != true {
		t.Errorf("body[check_cache_only] = %v, want true", body["check_cache_only"])
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./... -run TestExport -v`
Expected: FAIL — `c.Export undefined`.

- [ ] **Step 3: Write `export.go`**

```go
package turbobulk

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
)

// Export writes NetBox data to a local JSONL or Parquet file.
//
// The server caches exports: when nothing has changed since the last identical
// export it answers immediately with the cached file instead of running a new
// job. A 304 Not Modified, which WithClientCacheKey can provoke, is reported
// through StatusCode rather than as an error.
func (c *Client) Export(ctx context.Context, model string, opts ...ExportOption) (*ExportResult, error) {
	r := newRequest()
	r.progress = c.progress
	r.body["model"] = model
	r.body["format"] = "jsonl"
	r.body["include_custom_fields"] = true
	r.body["include_tags"] = true
	for _, o := range opts {
		o.applyExport(r)
	}
	r.operationLabel = "export " + model

	format, _ := r.body["format"].(string)

	resp, err := c.postJSON(ctx, c.apiBase()+"/export/", r.body)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	// A 304 means the caller's cached copy is current. Not an error.
	if resp.StatusCode == http.StatusNotModified {
		out := &ExportResult{}
		_ = decodeJSON(resp, out)
		out.StatusCode = http.StatusNotModified
		out.Cached = true
		return out, nil
	}

	if err := c.checkResponse(resp); err != nil {
		return nil, err
	}

	var out ExportResult
	if err := decodeJSON(resp, &out); err != nil {
		return nil, err
	}
	out.StatusCode = resp.StatusCode

	// check_cache_only reports status without creating a job or downloading.
	if v, _ := r.body["check_cache_only"].(bool); v {
		return &out, nil
	}

	// Cache hit: the file already exists server-side.
	if resp.StatusCode == http.StatusOK && out.Cached {
		if out.DownloadURL != "" {
			path, err := c.downloadExportFile(ctx, out.DownloadURL, r.outputPath, format)
			if err != nil {
				return nil, err
			}
			out.Path = path
		}
		return &out, nil
	}

	if !r.wait {
		return &out, nil
	}
	if out.JobID == "" {
		return nil, &ValidationError{Msg: "turbobulk: no job_id in export response"}
	}

	job, err := c.waitForJob(ctx, out.JobID, r)
	if err != nil {
		return nil, err
	}

	result := &ExportResult{JobResult: *job, StatusCode: resp.StatusCode, Cached: false}
	path, err := c.downloadExportFile(ctx, exportDownloadURL(c, job), r.outputPath, format)
	if err != nil {
		return nil, err
	}
	result.Path = path
	return result, nil
}

// CheckExportCache reports whether a cached export exists for the given
// parameters without creating a job or downloading anything.
func (c *Client) CheckExportCache(ctx context.Context, model string, opts ...ExportOption) (*ExportResult, error) {
	return c.Export(ctx, model, append(opts, WithCheckCacheOnly(), WithNoWait())...)
}

// exportDownloadURL resolves where a finished export can be fetched from,
// preferring the top-level download_url, then data.file_url, then the
// constructed job download endpoint.
func exportDownloadURL(c *Client, job *JobResult) string {
	if u := stringField(job.Raw, "download_url"); u != "" {
		return u
	}
	if job.Data != nil && job.Data.FileURL != "" {
		return job.Data.FileURL
	}
	return c.apiBase() + "/jobs/" + job.JobID + "/download/"
}

// stringField reads a string out of a raw JSON field map.
func stringField(raw map[string]json.RawMessage, key string) string {
	v, ok := raw[key]
	if !ok {
		return ""
	}
	var s string
	if err := json.Unmarshal(v, &s); err != nil {
		return ""
	}
	return s
}

// downloadExportFile fetches an export to disk.
//
// Redirects are followed manually: cloud storage answers with a 302 to a
// presigned URL that rejects requests carrying an Authorization header, so the
// second request is made with a bare client. The body is streamed rather than
// buffered.
func (c *Client) downloadExportFile(ctx context.Context, rawURL, outputPath, format string) (string, error) {
	if strings.HasPrefix(rawURL, "/") {
		rawURL = c.BaseURL + rawURL
	}

	req, err := c.newRequest(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", err
	}
	resp, err := c.do(req, "download "+rawURL)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if isRedirect(resp.StatusCode) {
		location := resp.Header.Get("Location")
		if location == "" {
			return "", &HTTPError{StatusCode: resp.StatusCode, Status: resp.Status}
		}
		resp.Body.Close()

		bare, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
		if err != nil {
			return "", &ConnectionError{Op: "build presigned request", Err: err}
		}
		// Deliberately no Authorization header: presigned URLs reject signed
		// requests that also carry one.
		resp, err = (&http.Client{Transport: c.httpClient.Transport}).Do(bare)
		if err != nil {
			return "", &ConnectionError{Op: "download from presigned URL", Err: err}
		}
		defer resp.Body.Close()
	}

	if err := c.checkResponse(resp); err != nil {
		return "", err
	}

	dest := outputPath
	if dest == "" {
		suffix := ".jsonl.gz"
		if format == "parquet" {
			suffix = ".parquet"
		}
		f, err := os.CreateTemp("", "turbobulk-export-*"+suffix)
		if err != nil {
			return "", &ConnectionError{Op: "create temp file", Err: err}
		}
		dest = f.Name()
		f.Close()
	}

	f, err := os.Create(dest)
	if err != nil {
		return "", &ConnectionError{Op: "create " + dest, Err: err}
	}
	defer f.Close()

	if _, err := io.Copy(f, resp.Body); err != nil {
		return "", &ConnectionError{Op: "write " + dest, Err: err}
	}
	return dest, nil
}

func isRedirect(code int) bool {
	return code == http.StatusMovedPermanently ||
		code == http.StatusFound ||
		code == http.StatusSeeOther ||
		code == http.StatusTemporaryRedirect ||
		code == http.StatusPermanentRedirect
}
```

Add `"encoding/json"` to the imports for `stringField`.

`os.CreateTemp` with a pattern containing `*` puts the random part where the `*` is, so `"turbobulk-export-*.jsonl.gz"` yields `turbobulk-export-1234.jsonl.gz` — the full two-part suffix is preserved.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./... -v`
Expected: PASS, all tests from Tasks 1-8.

- [ ] **Step 5: Verify and commit**

```bash
gofmt -l . && go vet ./...
git add export.go export_test.go
git commit -m "feat: add Export with caching and redirect-safe downloads"
```

---

### Task 9: REST helpers

**Files:**
- Create: `rest.go`, `rest_test.go`

**Interfaces:**
- Consumes: `c.get`, `c.BaseURL` (Task 4).
- Produces: `RESTGet(ctx, endpoint string, params url.Values) (map[string]any, error)`, `RESTGetAll(ctx, endpoint string, params url.Values) ([]map[string]any, error)`, `ContentTypeID(ctx, appLabel, model string) (int, error)`. The examples module uses all three heavily.

**Ports:** `$PY/src/turbobulk_client/client.py:726-795`.

`RESTGetAll` pagination, from `client.py:745-774`: set `limit=1000`, request, append `results`, then read the `next` URL, parse its `offset` query parameter, set that as the next request's `offset`, and repeat until `next` is absent or empty.

- [ ] **Step 1: Write the failing test `rest_test.go`**

```go
package turbobulk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/netboxlabs/turbobulk/internal/testutil"
)

func TestRESTGetNormalizesEndpointAndParams(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"count":1,"results":[{"id":1}]}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.RESTGet(context.Background(), "api/dcim/sites/", url.Values{"name": {"nyc"}})
	if err != nil {
		t.Fatalf("RESTGet: %v", err)
	}
	rec := srv.Last(t)
	if rec.Path != "/api/dcim/sites/" {
		t.Errorf("path = %q, want a leading slash to be added", rec.Path)
	}
	if !strings.Contains(rec.Query, "name=nyc") {
		t.Errorf("query = %q, missing name=nyc", rec.Query)
	}
	if got["count"] != float64(1) {
		t.Errorf("count = %v", got["count"])
	}
}

func TestRESTGetAllFollowsPagination(t *testing.T) {
	var srvURL string
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		offset := r.URL.Query().Get("offset")
		switch offset {
		case "", "0":
			fmt.Fprintf(w, `{"results":[{"id":1},{"id":2}],"next":%q}`,
				srvURL+"/api/dcim/sites/?limit=1000&offset=1000")
		case "1000":
			fmt.Fprintf(w, `{"results":[{"id":3}],"next":null}`)
		default:
			t.Errorf("unexpected offset %q", offset)
		}
	})
	srvURL = srv.URL
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.RESTGetAll(context.Background(), "/api/dcim/sites/", nil)
	if err != nil {
		t.Fatalf("RESTGetAll: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d results, want 3", len(got))
	}
	if got[2]["id"] != float64(3) {
		t.Errorf("results[2][id] = %v, want 3", got[2]["id"])
	}

	first := srv.Requests()[0]
	if !strings.Contains(first.Query, "limit=1000") {
		t.Errorf("first query = %q, want limit=1000", first.Query)
	}
}

func TestRESTGetAllStopsOnEmptyNext(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"results":[{"id":1}],"next":""}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.RESTGetAll(context.Background(), "/api/dcim/sites/", nil)
	if err != nil {
		t.Fatalf("RESTGetAll: %v", err)
	}
	if len(got) != 1 {
		t.Errorf("got %d results, want 1", len(got))
	}
	if n := len(srv.Requests()); n != 1 {
		t.Errorf("made %d requests, want 1", n)
	}
}

func TestContentTypeIDReturnsFirstMatch(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"results":[{"id":42,"app_label":"dcim","model":"interface"}]}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.ContentTypeID(context.Background(), "dcim", "interface")
	if err != nil {
		t.Fatalf("ContentTypeID: %v", err)
	}
	if got != 42 {
		t.Errorf("ContentTypeID = %d, want 42", got)
	}
	rec := srv.Last(t)
	if rec.Path != "/api/core/object-types/" {
		t.Errorf("path = %q", rec.Path)
	}
	q, _ := url.ParseQuery(rec.Query)
	if q.Get("app_label") != "dcim" || q.Get("model") != "interface" {
		t.Errorf("query = %q", rec.Query)
	}
}

func TestContentTypeIDNotFound(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"results":[]}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.ContentTypeID(context.Background(), "dcim", "nonexistent")
	if err == nil {
		t.Fatal("ContentTypeID succeeded with no results")
	}
	if !errors.Is(err, ErrTurboBulk) {
		t.Errorf("error does not unwrap to ErrTurboBulk: %v", err)
	}
	if !strings.Contains(err.Error(), "dcim.nonexistent") {
		t.Errorf("error = %q, want it to name the missing type", err)
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./... -run TestREST -v`
Expected: FAIL — `c.RESTGet undefined`.

- [ ] **Step 3: Write `rest.go`**

```go
package turbobulk

import (
	"context"
	"fmt"
	"net/url"
	"strings"
)

// RESTGet issues a GET against the NetBox REST API and returns the decoded
// JSON object. The endpoint is relative to the base URL, with or without a
// leading slash — for example "/api/dcim/sites/".
func (c *Client) RESTGet(ctx context.Context, endpoint string, params url.Values) (map[string]any, error) {
	if !strings.HasPrefix(endpoint, "/") {
		endpoint = "/" + endpoint
	}
	var out map[string]any
	if err := c.get(ctx, c.BaseURL+endpoint, params, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// RESTGetAll retrieves every page of a paginated NetBox REST endpoint and
// returns the concatenated results.
func (c *Client) RESTGetAll(ctx context.Context, endpoint string, params url.Values) ([]map[string]any, error) {
	q := url.Values{}
	for k, vs := range params {
		for _, v := range vs {
			q.Add(k, v)
		}
	}
	q.Set("limit", "1000")

	var all []map[string]any
	for {
		page, err := c.RESTGet(ctx, endpoint, q)
		if err != nil {
			return nil, err
		}

		if results, ok := page["results"].([]any); ok {
			for _, item := range results {
				if m, ok := item.(map[string]any); ok {
					all = append(all, m)
				}
			}
		}

		next, _ := page["next"].(string)
		if next == "" {
			return all, nil
		}
		parsed, err := url.Parse(next)
		if err != nil {
			return all, nil
		}
		offset := parsed.Query().Get("offset")
		if offset == "" {
			return all, nil
		}
		q.Set("offset", offset)
	}
}

// ContentTypeID resolves a model's ContentType primary key, which generic
// foreign keys such as CableTermination.termination_type require.
func (c *Client) ContentTypeID(ctx context.Context, appLabel, model string) (int, error) {
	page, err := c.RESTGet(ctx, "/api/core/object-types/", url.Values{
		"app_label": {appLabel},
		"model":     {model},
	})
	if err != nil {
		return 0, err
	}

	results, _ := page["results"].([]any)
	if len(results) == 0 {
		return 0, &ValidationError{
			Msg: fmt.Sprintf("turbobulk: ContentType not found: %s.%s", appLabel, model),
		}
	}
	first, ok := results[0].(map[string]any)
	if !ok {
		return 0, &ValidationError{Msg: "turbobulk: malformed object-types response"}
	}
	id, ok := first["id"].(float64)
	if !ok {
		return 0, &ValidationError{Msg: "turbobulk: object-types response has no numeric id"}
	}
	return int(id), nil
}
```

- [ ] **Step 4: Run the full suite with the race detector**

Run: `go test -race ./... -v`
Expected: PASS, all tests from Tasks 1-9, no race warnings.

- [ ] **Step 5: Confirm the root module is still dependency-free**

Run:
```bash
go mod tidy && git diff --exit-code go.mod && grep -c "^require" go.mod || echo "no require directives — correct"
```
Expected: `go.mod` unchanged, no `require` block.

- [ ] **Step 6: Commit**

```bash
gofmt -l . && go vet ./...
git add rest.go rest_test.go
git commit -m "feat: add REST passthrough helpers and ContentTypeID"
```

---

## Phase 2: Examples Module Infrastructure

### Task 10: Examples module and JSONL helpers

**Files:**
- Create: `examples/go.mod`, `examples/internal/jsonlutil/jsonlutil.go`, `examples/internal/jsonlutil/jsonlutil_test.go`, `examples/data/.gitkeep`

**Interfaces:**
- Consumes: the root module through the replace directive.
- Produces: package `jsonlutil` with `Create`, `CreatePK`, `CreateStreaming`, `Read`, `RowCount`. Every example uses at least one.

**Ports:** `$PY/examples/common/parquet_utils.py:30-172` (the JSONL half).

Python's `create_jsonl(rows, path, compress=True)` used `path.with_suffix()` to swap the extension, so callers passed an extensionless path. In Go the caller passes the full destination path and `Create` takes an explicit `compress` argument — `with_suffix` has no clean Go equivalent and the implicit rewriting surprised callers.

- [ ] **Step 1: Write `examples/go.mod`**

```
module github.com/netboxlabs/turbobulk/examples

go 1.26.5

require github.com/parquet-go/parquet-go v0.30.1

replace github.com/netboxlabs/turbobulk => ../
```

Then add the root module as a requirement:

```bash
cd examples && go mod edit -require=github.com/netboxlabs/turbobulk@v0.0.0
```

- [ ] **Step 2: Create the data directory placeholder**

```bash
mkdir -p examples/data && touch examples/data/.gitkeep
```

- [ ] **Step 3: Write the failing test `examples/internal/jsonlutil/jsonlutil_test.go`**

```go
package jsonlutil

import (
	"path/filepath"
	"testing"
)

func TestCreateAndReadGzipped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sites.jsonl.gz")
	rows := []map[string]any{
		{"name": "site-1", "slug": "site-1", "status": "active"},
		{"name": "site-2", "slug": "site-2", "status": "planned"},
	}

	if err := Create(rows, path, true); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("read %d rows, want 2", len(got))
	}
	if got[0]["name"] != "site-1" || got[1]["status"] != "planned" {
		t.Errorf("round-trip mismatch: %+v", got)
	}
}

func TestCreateAndReadPlain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sites.jsonl")
	rows := []map[string]any{{"name": "site-1"}}

	if err := Create(rows, path, false); err != nil {
		t.Fatalf("Create: %v", err)
	}
	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 1 || got[0]["name"] != "site-1" {
		t.Errorf("round-trip mismatch: %+v", got)
	}
}

func TestReadDetectsGzipByMagicBytesNotExtension(t *testing.T) {
	// A gzipped file named .jsonl must still be read correctly. Example 03
	// relies on this, since exports arrive gzipped under varying names.
	path := filepath.Join(t.TempDir(), "misleading.jsonl")
	if err := Create([]map[string]any{{"n": 1.0}}, path, true); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 1 || got[0]["n"] != 1.0 {
		t.Errorf("gzip was not detected by magic bytes: %+v", got)
	}
}

func TestRowCount(t *testing.T) {
	path := filepath.Join(t.TempDir(), "r.jsonl.gz")
	rows := make([]map[string]any, 17)
	for i := range rows {
		rows[i] = map[string]any{"i": i}
	}
	if err := Create(rows, path, true); err != nil {
		t.Fatalf("Create: %v", err)
	}

	n, err := RowCount(path)
	if err != nil {
		t.Fatalf("RowCount: %v", err)
	}
	if n != 17 {
		t.Errorf("RowCount = %d, want 17", n)
	}
}

func TestCreatePK(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ids.jsonl.gz")
	if err := CreatePK([]int{1, 2, 3}, path, true); err != nil {
		t.Fatalf("CreatePK: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("read %d rows, want 3", len(got))
	}
	if got[0]["id"] != 1.0 {
		t.Errorf("rows[0][id] = %v, want 1", got[0]["id"])
	}
	if len(got[0]) != 1 {
		t.Errorf("rows[0] has %d keys, want only id", len(got[0]))
	}
}

func TestCreateStreaming(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stream.jsonl.gz")

	seq := func(yield func(map[string]any) bool) {
		for i := range 100 {
			if !yield(map[string]any{"i": i}) {
				return
			}
		}
	}

	if err := CreateStreaming(seq, path, true); err != nil {
		t.Fatalf("CreateStreaming: %v", err)
	}
	n, err := RowCount(path)
	if err != nil {
		t.Fatalf("RowCount: %v", err)
	}
	if n != 100 {
		t.Errorf("RowCount = %d, want 100", n)
	}
}

func TestReadSkipsBlankLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "blanks.jsonl")
	if err := writeRaw(path, "{\"a\":1}\n\n\n{\"a\":2}\n"); err != nil {
		t.Fatalf("writeRaw: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 2 {
		t.Errorf("read %d rows, want 2 (blank lines must be skipped)", len(got))
	}
}
```

Add the tiny helper the last test needs, in the test file:

```go
func writeRaw(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o600)
}
```

with `"os"` imported.

- [ ] **Step 4: Run the test to verify it fails**

Run: `cd examples && go test ./internal/jsonlutil/ -v`
Expected: FAIL — `undefined: Create`.

- [ ] **Step 5: Write `examples/internal/jsonlutil/jsonlutil.go`**

```go
// Package jsonlutil reads and writes JSON Lines files, optionally gzipped.
//
// JSONL is TurboBulk's default data format: one JSON object per line, with
// gzip compression recommended for anything sizeable.
package jsonlutil

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"os"
)

// Create writes rows to path, one JSON object per line, gzipping when compress
// is true. The caller supplies the complete filename including extension.
func Create(rows []map[string]any, path string, compress bool) error {
	return CreateStreaming(func(yield func(map[string]any) bool) {
		for _, r := range rows {
			if !yield(r) {
				return
			}
		}
	}, path, compress)
}

// CreatePK writes a file containing only an "id" column, the shape bulk delete
// expects.
func CreatePK(ids []int, path string, compress bool) error {
	return CreateStreaming(func(yield func(map[string]any) bool) {
		for _, id := range ids {
			if !yield(map[string]any{"id": id}) {
				return
			}
		}
	}, path, compress)
}

// CreateStreaming writes rows pulled from seq without holding them all in
// memory, which matters for the million-row examples.
func CreateStreaming(seq iter.Seq[map[string]any], path string, compress bool) error {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	defer f.Close()

	var w io.Writer = f
	var gz *gzip.Writer
	if compress {
		gz = gzip.NewWriter(f)
		w = gz
	}
	buf := bufio.NewWriterSize(w, 1<<16)

	enc := json.NewEncoder(buf)
	var encErr error
	for row := range seq {
		// Encode appends its own newline, which is exactly the JSONL framing.
		if err := enc.Encode(row); err != nil {
			encErr = fmt.Errorf("encode row: %w", err)
			break
		}
	}
	if encErr != nil {
		return encErr
	}

	if err := buf.Flush(); err != nil {
		return fmt.Errorf("flush %s: %w", path, err)
	}
	if gz != nil {
		if err := gz.Close(); err != nil {
			return fmt.Errorf("close gzip %s: %w", path, err)
		}
	}
	return f.Sync()
}

// Read loads every row from path. Gzip is detected from the file's magic bytes
// rather than its extension, because exports arrive compressed under a variety
// of names.
func Read(path string) ([]map[string]any, error) {
	f, r, err := openMaybeGzip(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var rows []map[string]any
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(trimSpace(line)) == 0 {
			continue
		}
		var row map[string]any
		if err := json.Unmarshal(line, &row); err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
		rows = append(rows, row)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return rows, nil
}

// RowCount counts non-blank lines in path without decoding them.
func RowCount(path string) (int, error) {
	f, r, err := openMaybeGzip(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	n := 0
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		if len(trimSpace(sc.Bytes())) > 0 {
			n++
		}
	}
	if err := sc.Err(); err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	return n, nil
}

// openMaybeGzip opens path and returns a reader that transparently decompresses
// gzip, detected from the leading magic bytes. The caller closes the returned
// file.
func openMaybeGzip(path string) (*os.File, io.Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, fmt.Errorf("open %s: %w", path, err)
	}

	magic := make([]byte, 2)
	n, _ := io.ReadFull(f, magic)
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		f.Close()
		return nil, nil, fmt.Errorf("seek %s: %w", path, err)
	}

	if n == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(f)
		if err != nil {
			f.Close()
			return nil, nil, fmt.Errorf("gunzip %s: %w", path, err)
		}
		return f, gz, nil
	}
	return f, f, nil
}

func trimSpace(b []byte) []byte {
	start := 0
	for start < len(b) && isSpace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isSpace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}
```

- [ ] **Step 6: Run tests to verify they pass**

Run: `cd examples && go test ./internal/jsonlutil/ -v`
Expected: PASS, all seven tests.

- [ ] **Step 7: Verify and commit**

```bash
cd examples && gofmt -l . && go vet ./... && go mod tidy
cd .. && git add examples/go.mod examples/go.sum examples/internal/jsonlutil examples/data/.gitkeep
git commit -m "feat: add examples module and JSONL helpers"
```

---

### Task 11: Parquet helpers

**Files:**
- Create: `examples/internal/parquetutil/parquetutil.go`, `examples/internal/parquetutil/parquetutil_test.go`

**Interfaces:**
- Consumes: `github.com/parquet-go/parquet-go`.
- Produces: package `parquetutil` with `Create`, `CreatePK`, `Read`, `RowCount`, `Merge`, and the five `Schema*` helpers. Examples 05, 06, and 12 use these.

**Ports:** `$PY/examples/common/parquet_utils.py:179-359` (the Parquet half).

**Read the "Verified Findings" section at the top of this plan before writing any code here.** In particular: use required nodes, never `parquet.Optional`; and do not use `parquet.ReadFile` with a map type.

Column-oriented `map[string][]any` is kept as the interface because the examples are written against it, matching PyArrow's `pa.table(dict)`.

- [ ] **Step 1: Write the failing test `examples/internal/parquetutil/parquetutil_test.go`**

```go
package parquetutil

import (
	"path/filepath"
	"testing"
)

func TestCreateAndReadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sites.parquet")
	cols := map[string][]any{
		"name":   {"site-1", "site-2", "site-3"},
		"count":  {int64(1), int64(2), int64(3)},
		"ratio":  {1.5, 2.5, 3.5},
		"active": {true, false, true},
	}

	if err := Create(cols, path); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	for name, want := range cols {
		gotCol, ok := got[name]
		if !ok {
			t.Errorf("column %q missing", name)
			continue
		}
		if len(gotCol) != len(want) {
			t.Errorf("column %q has %d values, want %d", name, len(gotCol), len(want))
			continue
		}
		for i := range want {
			if gotCol[i] != want[i] {
				t.Errorf("column %q[%d] = %#v, want %#v", name, i, gotCol[i], want[i])
			}
		}
	}
}

// A Go zero value must survive the round trip. With parquet.Optional nodes,
// false would come back as nil.
func TestZeroValuesSurviveRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "zeros.parquet")
	cols := map[string][]any{
		"flag": {false, true, false},
		"n":    {int64(0), int64(5), int64(0)},
		"s":    {"", "x", ""},
		"f":    {0.0, 1.0, 0.0},
	}

	if err := Create(cols, path); err != nil {
		t.Fatalf("Create: %v", err)
	}
	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}

	if got["flag"][0] != false || got["flag"][2] != false {
		t.Errorf("false round-tripped as %#v (must not become nil)", got["flag"])
	}
	if got["n"][0] != int64(0) {
		t.Errorf("int64(0) round-tripped as %#v", got["n"][0])
	}
	if got["s"][0] != "" {
		t.Errorf("empty string round-tripped as %#v", got["s"][0])
	}
	if got["f"][0] != 0.0 {
		t.Errorf("0.0 round-tripped as %#v", got["f"][0])
	}
}

func TestRowCountReadsMetadataOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c.parquet")
	ids := make([]any, 250)
	for i := range ids {
		ids[i] = int64(i)
	}
	if err := Create(map[string][]any{"id": ids}, path); err != nil {
		t.Fatalf("Create: %v", err)
	}

	n, err := RowCount(path)
	if err != nil {
		t.Fatalf("RowCount: %v", err)
	}
	if n != 250 {
		t.Errorf("RowCount = %d, want 250", n)
	}
}

func TestCreatePK(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ids.parquet")
	if err := CreatePK([]int{10, 20, 30}, path); err != nil {
		t.Fatalf("CreatePK: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d columns, want only id", len(got))
	}
	if got["id"][0] != int64(10) {
		t.Errorf("id[0] = %#v, want int64(10)", got["id"][0])
	}
}

func TestMerge(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.parquet")
	b := filepath.Join(dir, "b.parquet")
	out := filepath.Join(dir, "merged.parquet")

	if err := Create(map[string][]any{"id": {int64(1), int64(2)}}, a); err != nil {
		t.Fatalf("Create a: %v", err)
	}
	if err := Create(map[string][]any{"id": {int64(3)}}, b); err != nil {
		t.Fatalf("Create b: %v", err)
	}

	if err := Merge([]string{a, b}, out); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	n, err := RowCount(out)
	if err != nil {
		t.Fatalf("RowCount: %v", err)
	}
	if n != 3 {
		t.Errorf("merged RowCount = %d, want 3", n)
	}
}

func TestCreateRejectsRaggedColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ragged.parquet")
	err := Create(map[string][]any{
		"a": {int64(1), int64(2)},
		"b": {int64(1)},
	}, path)
	if err == nil {
		t.Fatal("Create accepted columns of differing lengths")
	}
}

func TestCreateRejectsEmptyInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.parquet")
	if err := Create(map[string][]any{}, path); err == nil {
		t.Fatal("Create accepted an empty column map")
	}
}

func TestSchemaHelpersNameExpectedColumns(t *testing.T) {
	cases := []struct {
		name string
		got  []string
		want []string
	}{
		{"site", SchemaSite(), []string{"name", "slug", "status", "facility", "description"}},
		{"device", SchemaDevice(), []string{"name", "device_type_id", "role_id", "site_id", "rack_id",
			"position", "face", "status", "serial", "asset_tag", "custom_field_data"}},
		{"interface", SchemaInterface(), []string{"device_id", "name", "type", "enabled", "description"}},
		{"cable", SchemaCable(), []string{"type", "status", "label", "color", "length", "length_unit"}},
		{"cableTermination", SchemaCableTermination(), []string{"cable_id", "cable_end",
			"termination_type_id", "termination_id"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if len(tc.got) != len(tc.want) {
				t.Fatalf("got %v, want %v", tc.got, tc.want)
			}
			for i := range tc.want {
				if tc.got[i] != tc.want[i] {
					t.Errorf("[%d] = %q, want %q", i, tc.got[i], tc.want[i])
				}
			}
		})
	}
}
```

Note the schema helpers return `[]string` column names, not PyArrow schema objects. Python's `netbox_schema_*` returned `pa.Schema` values used to pin column types; in Go the type comes from the Go value, so the useful residue is the column list and its order. The Python FK columns were named without the `_id` suffix in `parquet_utils.py:312-326`, which contradicts `$PY/README.md:170-180` and the topology generator, both of which use `_id`. The Go helpers use `_id` — the correct form.

- [ ] **Step 2: Run the test to verify it fails**

Run: `cd examples && go test ./internal/parquetutil/ -v`
Expected: FAIL — `undefined: Create`.

- [ ] **Step 3: Write `examples/internal/parquetutil/parquetutil.go`**

```go
// Package parquetutil reads and writes Parquet files using column-oriented
// maps, mirroring the shape PyArrow's pa.table(dict) accepts.
//
// Parquet is TurboBulk's fastest input format for large datasets. JSONL is
// easier to produce and debug; see the jsonlutil package.
package parquetutil

import (
	"fmt"
	"os"
	"sort"

	"github.com/parquet-go/parquet-go"
)

// Create writes a Parquet file from column-oriented data. Every column must
// have the same number of values, and each column's values must share one Go
// type among string, int64, float64, and bool.
//
// Columns are written in alphabetical order, because the underlying schema is
// a map. Column order does not affect TurboBulk, which matches by name.
func Create(cols map[string][]any, path string) error {
	names, n, err := validate(cols)
	if err != nil {
		return err
	}

	group := parquet.Group{}
	for _, name := range names {
		node, err := nodeFor(cols[name][0])
		if err != nil {
			return fmt.Errorf("column %q: %w", name, err)
		}
		group[name] = node
	}
	schema := parquet.NewSchema("row", group)

	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	defer f.Close()

	w := parquet.NewGenericWriter[map[string]any](f, schema)
	rows := make([]map[string]any, n)
	for i := range n {
		row := make(map[string]any, len(names))
		for _, name := range names {
			row[name] = normalize(cols[name][i])
		}
		rows[i] = row
	}
	if _, err := w.Write(rows); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("close %s: %w", path, err)
	}
	return nil
}

// CreatePK writes a Parquet file containing only an "id" column, the shape
// bulk delete expects.
func CreatePK(ids []int, path string) error {
	vals := make([]any, len(ids))
	for i, id := range ids {
		vals[i] = int64(id)
	}
	return Create(map[string][]any{"id": vals}, path)
}

// Read loads a Parquet file into column-oriented data.
func Read(path string) (map[string][]any, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", path, err)
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}

	fields := pf.Schema().Fields()
	names := make([]string, len(fields))
	for i, fl := range fields {
		names[i] = fl.Name()
	}

	out := make(map[string][]any, len(names))
	for _, name := range names {
		out[name] = nil
	}

	buf := make([]parquet.Row, 256)
	for _, rg := range pf.RowGroups() {
		rr := parquet.NewRowGroupRowReader(rg)
		for {
			n, err := rr.ReadRows(buf)
			for _, row := range buf[:n] {
				for _, v := range row {
					idx := v.Column()
					if idx < 0 || idx >= len(names) {
						continue
					}
					out[names[idx]] = append(out[names[idx]], goValue(v))
				}
			}
			if err != nil {
				break
			}
		}
		rr.Close()
	}
	return out, nil
}

// RowCount returns the number of rows from the file's metadata, without
// scanning the data pages.
func RowCount(path string) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return 0, fmt.Errorf("stat %s: %w", path, err)
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	return int(pf.NumRows()), nil
}

// Merge concatenates several Parquet files that share a schema into one.
func Merge(inputs []string, output string) error {
	if len(inputs) == 0 {
		return fmt.Errorf("parquetutil: no input files to merge")
	}
	merged := map[string][]any{}
	for _, in := range inputs {
		cols, err := Read(in)
		if err != nil {
			return err
		}
		for name, vals := range cols {
			merged[name] = append(merged[name], vals...)
		}
	}
	return Create(merged, output)
}

// validate checks that the column map is non-empty and rectangular, returning
// the sorted column names and the row count.
func validate(cols map[string][]any) ([]string, int, error) {
	if len(cols) == 0 {
		return nil, 0, fmt.Errorf("parquetutil: no columns supplied")
	}
	names := make([]string, 0, len(cols))
	for name := range cols {
		names = append(names, name)
	}
	sort.Strings(names)

	n := len(cols[names[0]])
	if n == 0 {
		return nil, 0, fmt.Errorf("parquetutil: column %q has no values", names[0])
	}
	for _, name := range names {
		if len(cols[name]) != n {
			return nil, 0, fmt.Errorf(
				"parquetutil: column %q has %d values, but %q has %d — all columns must be the same length",
				name, len(cols[name]), names[0], n)
		}
	}
	return names, n, nil
}

// nodeFor picks a required Parquet node for a Go value.
//
// Required, never parquet.Optional: with an optional node a Go zero value is
// written as null, so false would read back as nil.
func nodeFor(v any) (parquet.Node, error) {
	switch v.(type) {
	case string:
		return parquet.String(), nil
	case int64:
		return parquet.Int(64), nil
	case int:
		return parquet.Int(64), nil
	case float64:
		return parquet.Leaf(parquet.DoubleType), nil
	case bool:
		return parquet.Leaf(parquet.BooleanType), nil
	default:
		return nil, fmt.Errorf("unsupported type %T (use string, int64, float64, or bool)", v)
	}
}

// normalize widens an int to the int64 the schema declares, so callers can
// pass either.
func normalize(v any) any {
	if i, ok := v.(int); ok {
		return int64(i)
	}
	return v
}

// goValue converts a Parquet value back to a Go value.
func goValue(v parquet.Value) any {
	if v.IsNull() {
		return nil
	}
	switch v.Kind() {
	case parquet.Boolean:
		return v.Boolean()
	case parquet.Int32:
		return int64(v.Int32())
	case parquet.Int64:
		return v.Int64()
	case parquet.Float:
		return float64(v.Float())
	case parquet.Double:
		return v.Double()
	default:
		return v.String()
	}
}

// Column-name helpers for common NetBox models. Foreign-key columns carry the
// _id suffix TurboBulk requires.

// SchemaSite returns the column names for dcim.site.
func SchemaSite() []string {
	return []string{"name", "slug", "status", "facility", "description"}
}

// SchemaDevice returns the column names for dcim.device.
func SchemaDevice() []string {
	return []string{"name", "device_type_id", "role_id", "site_id", "rack_id",
		"position", "face", "status", "serial", "asset_tag", "custom_field_data"}
}

// SchemaInterface returns the column names for dcim.interface.
func SchemaInterface() []string {
	return []string{"device_id", "name", "type", "enabled", "description"}
}

// SchemaCable returns the column names for dcim.cable.
func SchemaCable() []string {
	return []string{"type", "status", "label", "color", "length", "length_unit"}
}

// SchemaCableTermination returns the column names for dcim.cabletermination.
func SchemaCableTermination() []string {
	return []string{"cable_id", "cable_end", "termination_type_id", "termination_id"}
}
```

`Create` accepts both `int` and `int64` columns: `nodeFor` maps either to a 64-bit integer node, and `normalize` widens `int` values before they are written.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd examples && go test ./internal/parquetutil/ -v`
Expected: PASS, all eight tests. `TestZeroValuesSurviveRoundTrip` is the one that catches a mistaken use of `parquet.Optional`.

- [ ] **Step 5: Verify and commit**

```bash
cd examples && gofmt -l . && go vet ./... && go mod tidy
cd .. && git add examples/internal/parquetutil examples/go.mod examples/go.sum
git commit -m "feat: add Parquet helpers for the examples"
```

---

### Task 12: GPU datacenter topology generator

**Files:**
- Create: `examples/internal/topology/topology.go`, `examples/internal/topology/topology_test.go`

**Interfaces:**
- Consumes: nothing outside the stdlib.
- Produces: package `topology` with the `Config` struct, `Default()`, derived-count methods, `DeviceTypes`, `DeviceRoles`, `Devices`, `Interfaces`, `Cables`, `UpdateTerminationsWithCableIDs`, and `Summary`. Example 06 is the only consumer.

**Ports:** `$PY/examples/common/topology.py` in full.

**This is the highest-fidelity-risk task in the plan.** The generator produces names and cable pairings through specific integer arithmetic and zero-padded formatting. Transcribe the arithmetic literally from the Python; do not "clean it up". The tests below pin exact values computed from the Python source.

Defaults (`topology.py:41-61`): `Pods: 8`, `SpinesPerPod: 4`, `LeavesPerPod: 32`, `GPUServersPerLeaf: 16`, `NICsPerGPUServer: 8`, `SpinePorts: 64`, `LeafPorts: 64`, `Prefix: "gpu-dc"`, interface types all `"400gbase-x-qsfpdd"`, `FabricCableType: "mmf-om4"`, `FabricCableStatus: "connected"`.

Derived counts (`topology.py:63-107`):

| Method | Formula | Default value |
|---|---|---|
| `TotalSpines` | `Pods * SpinesPerPod` | 32 |
| `TotalLeaves` | `Pods * LeavesPerPod` | 256 |
| `TotalGPUServers` | `TotalLeaves * GPUServersPerLeaf` | 4096 |
| `TotalDevices` | sum of the three above | 4384 |
| `SpineDownlinks` | `SpinePorts` | 64 |
| `LeafUplinks` | `SpinesPerPod * 2` | 8 |
| `LeafDownlinks` | `LeafPorts - LeafUplinks` | 56 |
| `EstimatedCables` | `TotalLeaves*LeafUplinks + TotalGPUServers*NICsPerGPUServer` | 34816 |

Name formats — Go `fmt` equivalents of the Python f-strings:

| Thing | Python | Go |
|---|---|---|
| spine name | `f'{prefix}-spine-p{pod:02d}-s{s:02d}'` | `fmt.Sprintf("%s-spine-p%02d-s%02d", prefix, pod, s)` |
| spine serial | `f'SPN-{pod:02d}{s:02d}'` | `fmt.Sprintf("SPN-%02d%02d", pod, s)` |
| leaf name | `f'{prefix}-leaf-p{pod:02d}-r{l:02d}'` | `fmt.Sprintf("%s-leaf-p%02d-r%02d", prefix, pod, l)` |
| leaf serial | `f'LF-{pod:02d}{l:02d}'` | `fmt.Sprintf("LF-%02d%02d", pod, l)` |
| GPU name | `f'{prefix}-gpu-p{pod:02d}-r{l:02d}-u{g:02d}'` | `fmt.Sprintf("%s-gpu-p%02d-r%02d-u%02d", prefix, pod, l, g)` |
| GPU serial | `f'GPU-{server_num:06d}'` | `fmt.Sprintf("GPU-%06d", serverNum)` |
| interface | `f'eth{port + 1}'` | `fmt.Sprintf("eth%d", port+1)` |
| fabric cable | `f'{prefix}-fab-{cable_idx:06d}'` | `fmt.Sprintf("%s-fab-%06d", prefix, cableIdx)` |
| server cable | `f'{prefix}-srv-{cable_idx:06d}'` | `fmt.Sprintf("%s-srv-%06d", prefix, cableIdx)` |

**Cable generation, transcribed exactly** (`topology.py:307-418`). One shared `cableIdx` counter runs across both loops and is never reset.

Spine-to-leaf, for each pod, then each leaf `l` in that pod:
- `uplinkPort` starts at 1 and increments once per cable.
- For each spine `s` in the pod, for `redundant` in 0..1:
  - leaf interface key `"{leafName}:eth{uplinkPort}"`
  - `spinePort := (l*2 + redundant) % SpinePorts + 1`
  - spine interface key `"{spineName}:eth{spinePort}"`
  - label `"{prefix}-fab-{cableIdx:06d}"`, color `00ff00`
  - stage `(label, leafIface, spineIface)`, then `cableIdx++`, `uplinkPort++`

Leaf-to-server, for each pod, then each leaf `l`:
- `downlinkPort` starts at `LeafUplinks + 1`.
- For each GPU server `g`, for each `nic` in 0..NICsPerGPUServer-1:
  - leaf interface key `"{leafName}:eth{downlinkPort}"`
  - GPU interface key `"{gpuName}:eth{nic+1}"`
  - label `"{prefix}-srv-{cableIdx:06d}"`, color `0000ff`
  - stage, then `cableIdx++`, `downlinkPort++`

Terminations: for each staged triple, look up both interface IDs in the map; skip the pair entirely if either is missing. Otherwise emit two rows, A-side then B-side, both with `cable_id` placeholder `0` and a `_label` column used later to attach real cable IDs.

Interface maps are keyed `"deviceName:interfaceName"`.

Go does not guarantee map iteration order, but none of these loops iterate a map — they iterate integer ranges. Output order is deterministic. Keep it that way; do not introduce map iteration into the generation path.

- [ ] **Step 1: Write the failing test `examples/internal/topology/topology_test.go`**

```go
package topology

import (
	"strconv"
	"strings"
	"testing"
)

func TestDefaultDerivedCounts(t *testing.T) {
	c := Default()
	checks := []struct {
		name string
		got  int
		want int
	}{
		{"TotalSpines", c.TotalSpines(), 32},
		{"TotalLeaves", c.TotalLeaves(), 256},
		{"TotalGPUServers", c.TotalGPUServers(), 4096},
		{"TotalDevices", c.TotalDevices(), 4384},
		{"SpineDownlinks", c.SpineDownlinks(), 64},
		{"LeafUplinks", c.LeafUplinks(), 8},
		{"LeafDownlinks", c.LeafDownlinks(), 56},
		{"EstimatedCables", c.EstimatedCables(), 34816},
	}
	for _, ch := range checks {
		if ch.got != ch.want {
			t.Errorf("%s() = %d, want %d", ch.name, ch.got, ch.want)
		}
	}
}

// A small topology keeps the generated data checkable by hand.
func smallConfig() Config {
	c := Default()
	c.Pods = 2
	c.SpinesPerPod = 2
	c.LeavesPerPod = 2
	c.GPUServersPerLeaf = 2
	c.NICsPerGPUServer = 2
	c.SpinePorts = 8
	c.LeafPorts = 8
	return c
}

func TestDeviceNamesAndCounts(t *testing.T) {
	c := smallConfig()
	devs := c.Devices(1, map[string]int{
		"gpu-dc-spine-64x400g": 10,
		"gpu-dc-leaf-64x400g":  11,
		"gpu-dc-gpu-8x400g":    12,
	}, map[string]int{
		"gpu-dc-spine":      20,
		"gpu-dc-leaf":       21,
		"gpu-dc-gpu-server": 22,
	})

	names := devs["name"]
	// 2*2 spines + 2*2 leaves + 4 leaves * 2 servers = 4 + 4 + 8 = 16
	if len(names) != 16 {
		t.Fatalf("generated %d devices, want 16", len(names))
	}
	if names[0] != "gpu-dc-spine-p00-s00" {
		t.Errorf("first device = %v, want gpu-dc-spine-p00-s00", names[0])
	}
	if names[3] != "gpu-dc-spine-p01-s01" {
		t.Errorf("devices[3] = %v, want gpu-dc-spine-p01-s01", names[3])
	}
	if names[4] != "gpu-dc-leaf-p00-r00" {
		t.Errorf("devices[4] = %v, want gpu-dc-leaf-p00-r00", names[4])
	}
	if names[8] != "gpu-dc-gpu-p00-r00-u00" {
		t.Errorf("devices[8] = %v, want gpu-dc-gpu-p00-r00-u00", names[8])
	}

	serials := devs["serial"]
	if serials[0] != "SPN-0000" {
		t.Errorf("spine serial = %v, want SPN-0000", serials[0])
	}
	if serials[4] != "LF-0000" {
		t.Errorf("leaf serial = %v, want LF-0000", serials[4])
	}
	if serials[8] != "GPU-000000" {
		t.Errorf("first GPU serial = %v, want GPU-000000", serials[8])
	}
	if serials[15] != "GPU-000007" {
		t.Errorf("last GPU serial = %v, want GPU-000007", serials[15])
	}

	// FK columns must carry the _id suffix.
	for _, col := range []string{"device_type_id", "role_id", "site_id"} {
		if _, ok := devs[col]; !ok {
			t.Errorf("devices missing FK column %q", col)
		}
	}
	siteIDs := devs["site_id"]
	if siteIDs[0] != 1 {
		t.Errorf("site_id = %v, want 1", siteIDs[0])
	}
}

func TestInterfaceGeneration(t *testing.T) {
	c := smallConfig()
	devIDs := map[string]int{}
	id := 100
	for pod := range c.Pods {
		for s := range c.SpinesPerPod {
			devIDs[spineName(c.Prefix, pod, s)] = id
			id++
		}
	}
	for pod := range c.Pods {
		for l := range c.LeavesPerPod {
			devIDs[leafName(c.Prefix, pod, l)] = id
			id++
		}
	}
	for pod := range c.Pods {
		for l := range c.LeavesPerPod {
			for g := range c.GPUServersPerLeaf {
				devIDs[gpuName(c.Prefix, pod, l, g)] = id
				id++
			}
		}
	}

	ifaces := c.Interfaces(devIDs)
	names := ifaces["name"]
	// 4 spines*8 + 4 leaves*8 + 8 servers*2 = 32 + 32 + 16 = 80
	if len(names) != 80 {
		t.Fatalf("generated %d interfaces, want 80", len(names))
	}
	if names[0] != "eth1" {
		t.Errorf("first interface = %v, want eth1", names[0])
	}

	descs := ifaces["description"]
	if descs[0] != "Spine port 1" {
		t.Errorf("spine desc = %v, want \"Spine port 1\"", descs[0])
	}
	// Leaf interfaces start at index 32. LeafUplinks = SpinesPerPod*2 = 4,
	// so ports 1-4 are uplinks and 5-8 are downlinks.
	if descs[32] != "Uplink to spine 1" {
		t.Errorf("leaf desc[0] = %v, want \"Uplink to spine 1\"", descs[32])
	}
	if descs[36] != "Downlink to server 1" {
		t.Errorf("leaf desc[4] = %v, want \"Downlink to server 1\"", descs[36])
	}
	if descs[64] != "Fabric NIC 1" {
		t.Errorf("gpu desc[0] = %v, want \"Fabric NIC 1\"", descs[64])
	}

	if _, ok := ifaces["device_id"]; !ok {
		t.Error("interfaces missing device_id FK column")
	}
}

func TestInterfacesSkipUnknownDevices(t *testing.T) {
	c := smallConfig()
	// An empty device map means every lookup misses.
	ifaces := c.Interfaces(map[string]int{})
	names := ifaces["name"]
	if len(names) != 0 {
		t.Errorf("generated %d interfaces for unknown devices, want 0", len(names))
	}
}

func TestCableGenerationCountsAndLabels(t *testing.T) {
	c := smallConfig()

	// Build a complete interface map so no pair is skipped.
	ifaceIDs := map[string]int{}
	id := 1000
	add := func(dev string, ports int) {
		for p := 1; p <= ports; p++ {
			ifaceIDs[dev+":eth"+strconv.Itoa(p)] = id
			id++
		}
	}
	for pod := range c.Pods {
		for s := range c.SpinesPerPod {
			add(spineName(c.Prefix, pod, s), c.SpinePorts)
		}
		for l := range c.LeavesPerPod {
			add(leafName(c.Prefix, pod, l), c.LeafPorts)
			for g := range c.GPUServersPerLeaf {
				add(gpuName(c.Prefix, pod, l, g), c.NICsPerGPUServer)
			}
		}
	}

	cables, terms := c.Cables(ifaceIDs, 42)

	labels := cables["label"]
	// Spine-leaf: 4 leaves * LeafUplinks(4) = 16.
	// Leaf-server: 8 servers * 2 NICs = 16. Total 32.
	if len(labels) != 32 {
		t.Fatalf("generated %d cables, want 32", len(labels))
	}
	if labels[0] != "gpu-dc-fab-000000" {
		t.Errorf("first label = %v, want gpu-dc-fab-000000", labels[0])
	}
	if labels[15] != "gpu-dc-fab-000015" {
		t.Errorf("labels[15] = %v, want gpu-dc-fab-000015", labels[15])
	}
	// The cable index keeps counting across the two loops.
	if labels[16] != "gpu-dc-srv-000016" {
		t.Errorf("labels[16] = %v, want gpu-dc-srv-000016 (shared counter)", labels[16])
	}

	colors := cables["color"]
	if colors[0] != "00ff00" {
		t.Errorf("fabric color = %v, want 00ff00", colors[0])
	}
	if colors[16] != "0000ff" {
		t.Errorf("server color = %v, want 0000ff", colors[16])
	}

	// Two terminations per cable.
	ends := terms["cable_end"]
	if len(ends) != 64 {
		t.Fatalf("generated %d terminations, want 64", len(ends))
	}
	if ends[0] != "A" || ends[1] != "B" {
		t.Errorf("termination ends = %v, %v; want A then B", ends[0], ends[1])
	}

	ctIDs := terms["termination_type_id"]
	if ctIDs[0] != 42 {
		t.Errorf("termination_type_id = %v, want the ContentType ID 42", ctIDs[0])
	}
	cableIDs := terms["cable_id"]
	if cableIDs[0] != 0 {
		t.Errorf("cable_id = %v, want the 0 placeholder", cableIDs[0])
	}
}

func TestCablesSkipPairsWithMissingInterfaces(t *testing.T) {
	c := smallConfig()
	// No interfaces at all, so every pair is skipped.
	cables, terms := c.Cables(map[string]int{}, 42)

	labels := cables["label"]
	if len(labels) != 32 {
		t.Errorf("cables = %d, want 32 (cables are still generated)", len(labels))
	}
	ends := terms["cable_end"]
	if len(ends) != 0 {
		t.Errorf("terminations = %d, want 0 when interfaces are unknown", len(ends))
	}
}

func TestUpdateTerminationsWithCableIDs(t *testing.T) {
	terms := map[string][]any{
		"cable_id":            {0, 0, 0, 0},
		"cable_end":           {"A", "B", "A", "B"},
		"termination_type_id": {42, 42, 42, 42},
		"termination_id":      {1, 2, 3, 4},
		"_label":              {"c-1", "c-1", "c-2", "c-2"},
	}

	got := UpdateTerminationsWithCableIDs(terms, map[string]int{"c-1": 500})

	// c-2 has no cable ID, so both of its rows drop out.
	if len(got["cable_id"]) != 2 {
		t.Fatalf("kept %d rows, want 2", len(got["cable_id"]))
	}
	if got["cable_id"][0] != 500 || got["cable_id"][1] != 500 {
		t.Errorf("cable_id = %v, want both 500", got["cable_id"])
	}
	if _, ok := got["_label"]; ok {
		t.Error("_label must be dropped from the result")
	}
	if got["termination_id"][1] != 2 {
		t.Errorf("termination_id = %v, want the original values preserved", got["termination_id"])
	}
}

func TestDeviceTypesAndRoles(t *testing.T) {
	c := Default()

	types := c.DeviceTypes()
	if len(types) != 3 {
		t.Fatalf("got %d device types, want 3", len(types))
	}
	if types[0]["slug"] != "gpu-dc-spine-64x400g" {
		t.Errorf("types[0][slug] = %v", types[0]["slug"])
	}
	if types[2]["u_height"] != 6 {
		t.Errorf("GPU server u_height = %v, want 6", types[2]["u_height"])
	}

	roles := c.DeviceRoles()
	if len(roles) != 3 {
		t.Fatalf("got %d roles, want 3", len(roles))
	}
	if roles[0]["color"] != "ff0000" {
		t.Errorf("spine role color = %v, want ff0000", roles[0]["color"])
	}
}

func TestSummaryMentionsKeyNumbers(t *testing.T) {
	got := Default().Summary()
	for _, want := range []string{"gpu-dc", "4,384", "34,816"} {
		if !strings.Contains(got, want) {
			t.Errorf("Summary() = %q, missing %q", got, want)
		}
	}
}
```

The test calls unexported `spineName`, `leafName`, and `gpuName`. Define these in `topology.go` as package-level helpers taking `(prefix string, indices ...int)` as shown in the name-format table, and use them from the generation methods so names cannot drift between generators.

- [ ] **Step 2: Run the test to verify it fails**

Run: `cd examples && go test ./internal/topology/ -v`
Expected: FAIL — `undefined: Default`.

- [ ] **Step 3: Write `examples/internal/topology/topology.go`**

Implement against the tables and the transcribed cable algorithm above. Structure:

```go
// Package topology generates deterministic spine-leaf GPU datacenter data for
// the TurboBulk examples.
//
// The default configuration describes a fabric of 4,384 devices and roughly
// 34,816 cables. Raising Pods or NICsPerGPUServer scales it toward the 200,000
// cables example 06 advertises.
package topology

import (
	"fmt"
	"strings"
)

// Config describes a spine-leaf GPU cluster.
type Config struct {
	Pods              int
	SpinesPerPod      int
	LeavesPerPod      int
	GPUServersPerLeaf int
	NICsPerGPUServer  int

	SpinePorts int
	LeafPorts  int

	Prefix string

	SpineInterfaceType  string
	LeafInterfaceType   string
	ServerInterfaceType string

	FabricCableType   string
	FabricCableStatus string
}

// Default returns the standard topology: 8 pods, 32 spines, 256 leaves, and
// 4,096 GPU servers.
func Default() Config {
	return Config{
		Pods: 8, SpinesPerPod: 4, LeavesPerPod: 32,
		GPUServersPerLeaf: 16, NICsPerGPUServer: 8,
		SpinePorts: 64, LeafPorts: 64,
		Prefix:              "gpu-dc",
		SpineInterfaceType:  "400gbase-x-qsfpdd",
		LeafInterfaceType:   "400gbase-x-qsfpdd",
		ServerInterfaceType: "400gbase-x-qsfpdd",
		FabricCableType:     "mmf-om4",
		FabricCableStatus:   "connected",
	}
}
```

Then the derived-count methods per the table, the name helpers per the name table, and:

- `DeviceTypes() []map[string]any` — three entries from `topology.py:109-137`, keys `name`, `manufacturer`, `model`, `slug`, `u_height`; heights 2, 1, 6.
- `DeviceRoles() []map[string]any` — three entries from `topology.py:139-157`, keys `name`, `slug`, `color`; colors `ff0000`, `00ff00`, `0000ff`.
- `Devices(siteID int, typeIDs, roleIDs map[string]int) map[string][]any` — column-oriented, matching `parquetutil.Create`'s input and the Python `Dict[str, List[Any]]` — columns `name`, `device_type_id`, `role_id`, `site_id`, `status`, `serial`; spines, then leaves, then GPU servers; `status` always `"active"`.
- `Interfaces(deviceIDs map[string]int) map[string][]any` — columns `device_id`, `name`, `type`, `enabled`, `description`; skip a device whose name is absent from the map; `enabled` always `true`.
- `Cables(interfaceIDs map[string]int, terminationTypeID int) (cables, terminations map[string][]any)` — exactly the transcribed algorithm above.
- `UpdateTerminationsWithCableIDs(terms map[string][]any, labelToID map[string]int) map[string][]any` — from `topology.py:420-454`; drop rows whose label has no ID, and drop the `_label` column.
- `Summary() string` — from `topology.py:456-469`, with thousands separators on `TotalDevices` and `EstimatedCables`. Go has no `{:,}` verb; write a small `comma(int) string` helper.

Signature note: Python's `generate_devices` took an unused `rack_ids` parameter (`topology.py:164`). Drop it — an unused parameter is noise in Go and no caller passes it.

Return-type note: every generator returns `map[string][]any` — column name to column values. That is the Python `Dict[str, List[Any]]` shape, it is exactly what `parquetutil.Create` accepts, and it is what `UpdateTerminationsWithCableIDs` takes, so `Cables`'s terminations chain into it without conversion. Do NOT return `map[string]any` and make callers type-assert each column; that breaks the chain and adds friction at every call site in example 06.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd examples && go test ./internal/topology/ -v`
Expected: PASS, all ten tests.

- [ ] **Step 5: Verify and commit**

```bash
cd examples && gofmt -l . && go vet ./...
cd .. && git add examples/internal/topology
git commit -m "feat: add GPU datacenter topology generator"
```

---

### Task 13: Shared example runner

**Files:**
- Create: `examples/internal/runner/runner.go`, `examples/internal/runner/runner_test.go`

**Interfaces:**
- Consumes: `github.com/netboxlabs/turbobulk`.
- Produces: package `runner` with `Flags`, `Parse`, `Client`, `Section`, `Fatal`, and `TempPath`. All 14 example programs use it.

This package has no Python counterpart. It absorbs the `argparse` boilerplate duplicated across `$PY/examples/*.py` so each Go `main.go` holds only what makes that example interesting.

- [ ] **Step 1: Write the failing test `examples/internal/runner/runner_test.go`**

```go
package runner

import (
	"bytes"
	"strings"
	"testing"
)

func TestParseReadsFlags(t *testing.T) {
	f := Parse("test", []string{"--url", "http://nb:8080", "--token", "tok", "--prefix", "px", "--count", "7"})

	if f.URL != "http://nb:8080" {
		t.Errorf("URL = %q", f.URL)
	}
	if f.Token != "tok" {
		t.Errorf("Token = %q", f.Token)
	}
	if f.Prefix != "px" {
		t.Errorf("Prefix = %q", f.Prefix)
	}
	if f.Count != 7 {
		t.Errorf("Count = %d", f.Count)
	}
	if f.Cleanup {
		t.Error("Cleanup = true, want false when not passed")
	}
}

func TestParseDefaults(t *testing.T) {
	f := Parse("test", nil)
	if f.Prefix != "test" {
		t.Errorf("Prefix = %q, want the example name as the default", f.Prefix)
	}
	if f.Count != 0 {
		t.Errorf("Count = %d, want 0 when unset", f.Count)
	}
}

func TestParseCleanupFlag(t *testing.T) {
	f := Parse("test", []string{"--cleanup"})
	if !f.Cleanup {
		t.Error("Cleanup = false after --cleanup")
	}
}

func TestSectionFormatting(t *testing.T) {
	var buf bytes.Buffer
	Section(&buf, "STEP 1: EXPORT")

	got := buf.String()
	lines := strings.Split(strings.TrimRight(got, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("Section wrote %d lines, want 3", len(lines))
	}
	if lines[0] != strings.Repeat("=", 60) {
		t.Errorf("rule = %q, want 60 equals signs", lines[0])
	}
	if lines[1] != "STEP 1: EXPORT" {
		t.Errorf("title = %q", lines[1])
	}
	if lines[2] != lines[0] {
		t.Error("closing rule differs from the opening rule")
	}
}

func TestTempPathJoinsSystemTempDir(t *testing.T) {
	got := TempPath("hello_sites.jsonl.gz")
	if !strings.HasSuffix(got, "hello_sites.jsonl.gz") {
		t.Errorf("TempPath = %q, missing the filename", got)
	}
	if got == "hello_sites.jsonl.gz" {
		t.Error("TempPath did not prepend a directory")
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `cd examples && go test ./internal/runner/ -v`
Expected: FAIL — `undefined: Parse`.

- [ ] **Step 3: Write `examples/internal/runner/runner.go`**

```go
// Package runner holds the flag parsing, client setup, and output formatting
// shared by the TurboBulk examples, so each example's main.go carries only the
// part that illustrates its topic.
package runner

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/netboxlabs/turbobulk"
)

// Flags holds the command-line options common to the examples. An example that
// needs more can register them on its own FlagSet before calling Parse.
type Flags struct {
	URL     string
	Token   string
	Prefix  string
	Count   int
	Cleanup bool
}

// Parse reads the shared flags from args, defaulting Prefix to name. Pass
// os.Args[1:] as args.
func Parse(name string, args []string) Flags {
	var f Flags
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	fs.StringVar(&f.URL, "url", "", "NetBox URL (or set NETBOX_URL)")
	fs.StringVar(&f.Token, "token", "", "API token (or set NETBOX_TOKEN)")
	fs.StringVar(&f.Prefix, "prefix", name, "name prefix for created objects")
	fs.IntVar(&f.Count, "count", 0, "number of objects to create")
	fs.BoolVar(&f.Cleanup, "cleanup", false, "delete objects created by this example and exit")
	// Parse cannot fail: ExitOnError terminates the process on a bad flag.
	_ = fs.Parse(args)
	return f
}

// Client builds a TurboBulk client from the flags, falling back to the
// NETBOX_URL and NETBOX_TOKEN environment variables, with progress printed to
// stdout the way the Python examples printed it.
func Client(f Flags) (*turbobulk.Client, error) {
	opts := []turbobulk.ClientOption{
		turbobulk.WithProgress(turbobulk.LogProgress(os.Stdout)),
	}
	if f.URL != "" {
		opts = append(opts, turbobulk.WithBaseURL(f.URL))
	}
	if f.Token != "" {
		opts = append(opts, turbobulk.WithToken(f.Token))
	}
	return turbobulk.New(opts...)
}

// Section writes a titled banner, reproducing the examples' 60-character rules.
func Section(w io.Writer, title string) {
	rule := strings.Repeat("=", 60)
	fmt.Fprintf(w, "%s\n%s\n%s\n", rule, title, rule)
}

// Fatal prints err to stderr and exits non-zero. A *turbobulk.JobFailedError
// additionally reports the job result, matching the Python examples.
func Fatal(err error) {
	fmt.Fprintf(os.Stderr, "\nError: %v\n", err)

	var jf *turbobulk.JobFailedError
	if errors.As(err, &jf) && jf.Result != nil {
		fmt.Fprintf(os.Stderr, "Job %s ended as %q\n", jf.Result.JobID, jf.Result.Status)
		if jf.Result.Data != nil && jf.Result.Data.Error != nil {
			fmt.Fprintf(os.Stderr, "Details: %s\n", jf.Result.Data.Error.Message)
			if s := jf.Result.Data.Error.Suggestion; s != "" {
				fmt.Fprintf(os.Stderr, "Suggestion: %s\n", s)
			}
		}
	}
	os.Exit(1)
}

// TempPath returns name inside the system temp directory. The Python examples
// hardcoded /tmp, which is not portable.
func TempPath(name string) string {
	return filepath.Join(os.TempDir(), name)
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd examples && go test ./internal/runner/ -v`
Expected: PASS, all five tests.

- [ ] **Step 5: Verify the whole examples module builds**

Run: `cd examples && gofmt -l . && go vet ./... && go build ./...`
Expected: no output.

- [ ] **Step 6: Commit**

```bash
git add examples/internal/runner
git commit -m "feat: add shared example runner"
```

---

## Phase 3: Example Programs

### Common conventions for every example task

Read this once; Tasks 14-21 assume it.

**These are ports, not rewrites.** Same flags, same printed text, same NetBox operations, same order. When in doubt, match the Python output byte-for-byte. Read the source file end to end before writing Go.

**Skeleton every `main.go` follows:**

```go
// Example NN: <title>
//
// <the Python module docstring, reflowed as Go doc comments>
//
// Usage:
//
//	go run ./NN-name --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/netboxlabs/turbobulk"
	"github.com/netboxlabs/turbobulk/examples/internal/runner"
)

func main() {
	f := runner.Parse("<prefix-default>", os.Args[1:])

	c, err := runner.Client(f)
	if err != nil {
		runner.Fatal(err)
	}
	ctx := context.Background()
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	if f.Cleanup {
		if err := cleanup(ctx, c, f.Prefix); err != nil {
			runner.Fatal(err)
		}
		return
	}
	if err := run(ctx, c, f); err != nil {
		runner.Fatal(err)
	}
}

func run(ctx context.Context, c *turbobulk.Client, f runner.Flags) error {
	// the example body
	return nil
}
```

**Translation rules:**

| Python | Go |
|---|---|
| `client.load(model, path, mode='upsert')` | `c.Load(ctx, model, path, turbobulk.WithMode("upsert"))` |
| `client.load(..., verbose=True)` | omit — `runner.Client` installs `LogProgress(os.Stdout)` |
| `client.rest_get_all('/api/x/')` | `c.RESTGetAll(ctx, "/api/x/", nil)` |
| `client.rest_get(ep, params={'k': v})` | `c.RESTGet(ctx, ep, url.Values{"k": {v}})` |
| `result['data']['rows_affected']` | `res.Data.RowsAffected` (nil-check `res.Data`) |
| `result.get('status')` | `res.Status` |
| `result.get('path')` | `res.Path` (export only) |
| `f'{x:05d}'` | `fmt.Sprintf("%05d", x)` |
| `print(f"...")` | `fmt.Printf("...\n", ...)` |
| `'='*50` / `'='*60` | `strings.Repeat("=", 50)` / `runner.Section` for the 60-wide banners |
| `Path('/tmp/x.jsonl.gz')` | `runner.TempPath("x.jsonl.gz")` |
| writing JSONL inline | `jsonlutil.Create(rows, path, true)` |
| `random.choice(xs)` | `xs[rand.IntN(len(xs))]` using `math/rand/v2` |
| `random.sample(xs, k)` | shuffle a copy with `rand.Shuffle`, take the first k |
| `sys.exit(1)` on error | `runner.Fatal(err)` |

**Determinism:** the Python examples used unseeded `random`, so their output varied per run. Keep that — use `math/rand/v2` package-level functions, which are randomly seeded. Do not add a fixed seed; these are demos, not fixtures.

**Every example task's Definition of Done:**

1. `cd examples && go build ./...` succeeds.
2. `cd examples && go vet ./... && gofmt -l .` are clean.
3. `go run ./NN-name --help` prints the flags without contacting a server.
4. Reading the Go file beside the Python file shows the same sequence of operations and the same printed text.
5. No `client.` method is called that does not exist on `*turbobulk.Client`.

Examples are not unit tested: they require a live NetBox with TurboBulk enabled. They are verified by compilation, `--help`, and review. This is stated in the spec under Verification.

---

### Task 14: Examples 01-03

**Files:**
- Create: `examples/01-hello-turbobulk/main.go`, `examples/02-device-inventory/main.go`, `examples/03-export-transform/main.go`

**Interfaces:**
- Consumes: `turbobulk`, `runner`, `jsonlutil`.
- Produces: three runnable commands. Nothing imports them.

**Ports:** `$PY/examples/01_hello_turbobulk.py`, `02_device_inventory.py`, `03_export_transform.py`.

- [ ] **Step 1: Port example 01**

Source: `$PY/examples/01_hello_turbobulk.py` (97 lines). Flags: `--url`, `--token`, `--prefix` (default `hello`), `--count` (default 10) — set `f.Count` to 10 when `runner.Parse` returns 0.

Body: build `count` site rows with `name` and `slug` of `fmt.Sprintf("%s-dc-%02d", prefix, i)` for i in 1..count, `status` `"active"`, `description` `fmt.Sprintf("Hello TurboBulk site %d", i)`. Write to `runner.TempPath("hello_sites.jsonl.gz")` with `jsonlutil.Create`. Call `c.Load(ctx, "dcim.site", path)`. Print the summary block from `01_hello_turbobulk.py:79-85`: a 50-wide `=` rule, `SUCCESS!`, another rule, then `Status:`, `Rows:`, `Duration:` aligned as in the Python, and the view URL `{BaseURL}/dcim/sites/?q={prefix}`.

- [ ] **Step 2: Port example 02**

Source: `$PY/examples/02_device_inventory.py` (188 lines). Flags: `--prefix` default `inv`, `--count` default 1000.

Two helpers mirroring the Python functions:

- `referenceData(ctx, c)` — ports `get_reference_data` at `:29-64`. `RESTGetAll` on `/api/dcim/sites/`, `/api/dcim/device-types/`, `/api/dcim/device-roles/`, `/api/extras/tags/`. Return an error naming the missing type when sites, device types, or roles come back empty; tags may be empty. Print `  Found N sites` and so on.
- `generateDevices(ref, count, prefix)` — ports `:67-131`. Status distribution is 80 `active`, 15 `planned`, 5 `staged` in a 100-element slice picked from at random. 70% of devices get `serial` `fmt.Sprintf("SN-%s-%06d", strings.ToUpper(prefix), i)`; 30% get `asset_tag` `fmt.Sprintf("ASSET-%s-%06d", strings.ToUpper(prefix), i)`. Every device gets `custom_field_data` of `{"inventory_source": "turbobulk-example", "import_batch": prefix}`. When tags exist, attach `_tags` with 0-3 randomly sampled slugs.

FK columns are `device_type_id`, `role_id`, `site_id` — the `_id` suffix is mandatory. Extract IDs from the `map[string]any` results with a helper:

```go
// intField reads a numeric field from a decoded REST object. JSON numbers
// decode to float64, so a direct int assertion would always fail.
func intField(m map[string]any, key string) (int, bool) {
	v, ok := m[key].(float64)
	if !ok {
		return 0, false
	}
	return int(v), true
}
```

Summary block from `:167-174` adds a `Tags:` line reading `res.Data.TagsProcessed`.

- [ ] **Step 3: Port example 03**

Source: `$PY/examples/03_export_transform.py` (207 lines). Flags: `--url`, `--token`, and `--filter-prefix` (register this one on your own FlagSet, since `runner.Flags` has no field for it — or read it from a second `flag.String` before `runner.Parse`; simplest is to add a local FlagSet in this example and not use `runner.Parse` at all).

Three sections printed with `runner.Section`: `STEP 1: EXPORT - Fetching site data from NetBox`, `STEP 2: TRANSFORM - Modifying data`, `STEP 3: REIMPORT - Upserting changes to NetBox`.

Export with `WithFields("id", "name", "slug", "status", "description", "custom_field_data")` and `WithOutputPath(runner.TempPath("sites_export.jsonl.gz"))`, plus `WithFilters(map[string]any{"name__startswith": prefix})` when `--filter-prefix` is set. Read the result with `jsonlutil.Read(res.Path)` — the magic-byte detection from Task 10 is what makes this work regardless of the downloaded file's name.

Transform, per row, in this order (from `:110-133`):
1. Delete every key beginning with `_` — these are internal export columns that must not be reimported.
2. Read `custom_field_data`; if it decoded as a string, `json.Unmarshal` it into a map, falling back to an empty map on error. Set `etl_processed` true and `etl_source` `"turbobulk-example"`.
3. Set `description` to `existing + " [ETL processed]"`, or `"[ETL processed]"` when empty.

Reimport with `WithMode("upsert")` and `WithConflictFields("id")`.

Finish with the verification re-export from `:180-200`, wrapped so a failure prints `(Verification step skipped: ...)` rather than aborting — matching the Python's bare `except`.

Return early with the Python's message when the export yields zero rows (`:99-101`).

- [ ] **Step 4: Build and check the flags**

```bash
cd examples
go build ./...
go run ./01-hello-turbobulk --help
go run ./02-device-inventory --help
go run ./03-export-transform --help
```
Expected: each prints its flags and exits without contacting a server.

- [ ] **Step 5: Verify and commit**

```bash
cd examples && gofmt -l . && go vet ./...
cd .. && git add examples/01-hello-turbobulk examples/02-device-inventory examples/03-export-transform
git commit -m "feat: port examples 01-03 to Go"
```

---

### Task 15: Examples 04-05

**Files:**
- Create: `examples/04-interface-bulk/main.go`, `examples/05-cable-connections/main.go`

**Ports:** `$PY/examples/04_interface_bulk.py` (190 lines), `05_cable_connections.py` (243 lines).

- [ ] **Step 1: Port example 04**

Interface bulk creation, demonstrating dependency order: devices must exist before their interfaces. Fetch devices with `RESTGetAll` filtered to the prefix, generate interfaces per device, load `dcim.interface`. FK column is `device_id`.

- [ ] **Step 2: Port example 05**

Cable connections, demonstrating `CableTermination` and ContentType resolution. This is the first example calling `c.ContentTypeID(ctx, "dcim", "interface")`.

The three-phase pattern it teaches, which example 06 repeats at scale:
1. Load `dcim.cable` rows carrying a unique `label`.
2. Export `dcim.cable` filtered to those labels to learn the assigned cable IDs, building a label-to-ID map.
3. Load `dcim.cabletermination` rows with the real `cable_id`, `cable_end` of `"A"` or `"B"`, `termination_type_id` from `ContentTypeID`, and `termination_id` set to the interface ID.

Cables should be loaded with `validation_mode` `"full"` because cable models have cross-field validation the default `auto` mode skips. Note the Python example does NOT actually pass it — but `$PY/README.md:163-164` explicitly recommends it for cables ("Use full validation for complex models like cables"). The Go port follows the documented advice rather than the example's omission; record it as a deliberate divergence.

- [ ] **Step 3: Build, check flags, verify, commit**

```bash
cd examples && go build ./... && go vet ./... && gofmt -l .
go run ./04-interface-bulk --help && go run ./05-cable-connections --help
cd .. && git add examples/04-interface-bulk examples/05-cable-connections
git commit -m "feat: port examples 04-05 to Go"
```

---

### Task 16: Example 06 — GPU datacenter cabling

**Files:**
- Create: `examples/06-gpu-datacenter-cabling/main.go`

**Interfaces:**
- Consumes: `topology` (Task 12), `parquetutil` (Task 11), `jsonlutil`, `runner`, `turbobulk`.

**Ports:** `$PY/examples/06_gpu_datacenter_cabling.py` (510 lines) — the largest example.

It builds a full spine-leaf fabric end to end: manufacturer and device types and roles, then devices, then interfaces, then cables, then cable terminations, each stage feeding IDs to the next. It is the payoff example the README advertises as "200K cables".

- [ ] **Step 1: Read the Python source in full**

Run: `cat $PY/examples/06_gpu_datacenter_cabling.py`

Map each stage to a Go function before writing any code. The stage order is a hard dependency chain; getting it wrong produces foreign-key violations at load time.

- [ ] **Step 2: Port it**

Use `topology.Default()` and let flags override `Pods` and `NICsPerGPUServer` so users can scale toward 200K cables, as the Python's flags do. Print `cfg.Summary()` before starting.

The ID-harvesting pattern repeats at each stage: load, then export the just-loaded model filtered to the prefix, then build a name-to-ID map from the export. Write one helper rather than repeating it five times:

```go
// harvestIDs exports model filtered by filters and returns a map from the
// value of keyField to each row's id. It is how each load stage learns the
// primary keys the next stage needs for its foreign keys.
func harvestIDs(ctx context.Context, c *turbobulk.Client, model, keyField string,
	filters map[string]any) (map[string]int, error) {

	res, err := c.Export(ctx, model,
		turbobulk.WithFilters(filters),
		turbobulk.WithFields("id", keyField),
		turbobulk.WithForceRefresh(),
	)
	if err != nil {
		return nil, err
	}
	rows, err := jsonlutil.Read(res.Path)
	if err != nil {
		return nil, err
	}
	out := make(map[string]int, len(rows))
	for _, r := range rows {
		key, ok := r[keyField].(string)
		if !ok {
			continue
		}
		id, ok := r["id"].(float64)
		if !ok {
			continue
		}
		out[key] = int(id)
	}
	return out, nil
}
```

`WithForceRefresh` matters here: without it a cached export from a previous stage could return pre-load data, and every downstream FK would be wrong.

For interfaces the map key is `"deviceName:interfaceName"`, which the export cannot produce directly — export `id`, `device_id`, and `name`, then join through the device-ID map inverted to ID-to-name. Write that inversion explicitly.

- [ ] **Step 3: Build, check flags, verify, commit**

```bash
cd examples && go build ./... && go vet ./... && gofmt -l .
go run ./06-gpu-datacenter-cabling --help
cd .. && git add examples/06-gpu-datacenter-cabling
git commit -m "feat: port example 06 GPU datacenter cabling to Go"
```

---

### Task 17: Example 07 — post-operation hooks

**Files:**
- Create: `examples/07-post-hooks/main.go`

**Ports:** `$PY/examples/07_post_hooks.py` (361 lines).

Demonstrates `WithPostHooks`. The three hooks and their defaults, from `$PY/docs/api-reference.md:484-488`: `fix_denormalized` (true), `rebuild_search_index` (true), `fix_counters` (true).

Much of this file is explanatory `print` output rather than API calls. Port the text faithfully — it is the example's substance.

- [ ] **Step 1: Port it, build, check flags, verify, commit**

```bash
cd examples && go build ./... && go vet ./... && gofmt -l .
go run ./07-post-hooks --help
cd .. && git add examples/07-post-hooks
git commit -m "feat: port example 07 post-hooks to Go"
```

---

### Task 18: Example 08 — branching workflow

**Files:**
- Create: `examples/08-branching-workflow/main.go`

**Ports:** `$PY/examples/08_branching_workflow.py` (599 lines) — the longest example.

Demonstrates NetBox Branching: create a branch, load into it with `WithBranch`, export from it, then merge. Branch lifecycle calls go through `c.RESTGet` and the branching plugin's own endpoints, not through TurboBulk's.

`$PY/docs/branching.md` is the companion document; read it alongside the source.

- [ ] **Step 1: Read both sources**

```bash
cat $PY/examples/08_branching_workflow.py
cat $PY/docs/branching.md
```

- [ ] **Step 2: Port it**

Note that branch exports bypass the export cache server-side, per `client.py:458-460` — so no `WithForceRefresh` is needed when reading back from a branch, and adding one would be misleading. Keep the Python's behavior.

Branch provisioning and merging are asynchronous. The Python polls the branching API's own job endpoints; port that polling with the same intervals, using `c.RESTGet` in a loop. Do not reach for `c.WaitForJob` — that polls TurboBulk's job endpoint, which is a different resource.

- [ ] **Step 3: Build, check flags, verify, commit**

```bash
cd examples && go build ./... && go vet ./... && gofmt -l .
go run ./08-branching-workflow --help
cd .. && git add examples/08-branching-workflow
git commit -m "feat: port example 08 branching workflow to Go"
```

---

### Task 19: Examples 09-10

**Files:**
- Create: `examples/09-cached-exports/main.go`, `examples/10-validation-best-practices/main.go`

**Ports:** `$PY/examples/09_cached_exports.py` (253 lines), `10_validation_best_practices.py` (363 lines).

- [ ] **Step 1: Port example 09**

Export caching strategies: cold export, warm export hitting the cache, `WithForceRefresh` to bypass it, `CheckExportCache` to probe without creating a job, and `WithClientCacheKey` to provoke a 304.

Report `res.StatusCode` to distinguish 200 from 202 from 304, and `res.Cached` for hit versus miss. Both were `result['status_code']` and `result['cached']` in Python.

- [ ] **Step 2: Port example 10**

Validation patterns. Ports the five functions at `10_validation_best_practices.py:44-346`, including `example_handling_validation_errors` at `:156`.

The validation-result check at `:70-84` reads, in Go terms:

```go
data := res.Data
valid := res.Status == "completed" && data != nil && data.Valid && len(data.Errors) == 0
```

Print each entry of `data.Errors` with `%v` — the element type is unspecified, matching the Python which printed them raw.

Cover all three validation modes with `WithValidationMode("none"/"auto"/"full")` and show `Validate` versus `Load(..., WithDryRun())` as equivalent paths.

- [ ] **Step 3: Build, check flags, verify, commit**

```bash
cd examples && go build ./... && go vet ./... && gofmt -l .
go run ./09-cached-exports --help && go run ./10-validation-best-practices --help
cd .. && git add examples/09-cached-exports examples/10-validation-best-practices
git commit -m "feat: port examples 09-10 to Go"
```

---

### Task 20: Examples 11-12

**Files:**
- Create: `examples/11-event-streams/main.go`, `examples/12-format-comparison/main.go`

**Ports:** `$PY/examples/11_event_streams.py` (209 lines), `12_format_comparison.py` (200 lines).

**Example 11 carries the fix from the spec's fourth decision.** The Python calls two methods that do not exist:

- `client.wait_for_job(...)` at `:96` and `:133`. In Go this is `c.WaitForJob(ctx, jobID)`, exported in Task 6. But note the surrounding `if result.get('status') == 'pending'` guard is dead code in the Go port: `Load` already polls to completion by default, so `res.Status` is `"completed"` when it returns. Drop the guard and the `WaitForJob` call rather than porting an unreachable branch. Keep `WaitForJob` exported — it is genuinely useful for `WithNoWait` callers, and Task 6 tests it directly.
- `client.delete_by_filter('dcim.site', {'slug__startswith': prefix}, ...)` at `:189`. No such endpoint exists in `$PY/docs/api-reference.md`. Reimplement `cleanup` with the export-then-delete-by-ID pattern used elsewhere:

```go
// cleanup removes the sites this example created. There is no delete-by-filter
// endpoint, so the IDs are exported first and then deleted by primary key.
func cleanup(ctx context.Context, c *turbobulk.Client, prefix string) error {
	res, err := c.Export(ctx, "dcim.site",
		turbobulk.WithFilters(map[string]any{"slug__startswith": prefix}),
		turbobulk.WithFields("id"),
		turbobulk.WithForceRefresh(),
	)
	if err != nil {
		return err
	}
	rows, err := jsonlutil.Read(res.Path)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		fmt.Println("No objects to clean up")
		return nil
	}

	ids := make([]int, 0, len(rows))
	for _, r := range rows {
		if id, ok := r["id"].(float64); ok {
			ids = append(ids, int(id))
		}
	}

	path := runner.TempPath(prefix + "_cleanup_ids.jsonl.gz")
	if err := jsonlutil.CreatePK(ids, path, true); err != nil {
		return err
	}

	del, err := c.Delete(ctx, "dcim.site", path, turbobulk.WithDispatchEvents(false))
	if err != nil {
		return err
	}
	deleted := 0
	if del.Data != nil {
		deleted = del.Data.RowsDeleted
	}
	fmt.Printf("Deleted %d sites\n", deleted)
	return nil
}
```

- [ ] **Step 1: Port example 11 with the two fixes above**

Everything else ports directly: the four explanatory sections, the normal load, the `WithDispatchEvents(false)` bulk load, and the `event_dispatch_job_id` reporting via `res.Data.EventDispatchJobID`.

- [ ] **Step 2: Port example 12**

JSONL versus Parquet, side by side. Generates the same data in both formats with `jsonlutil.Create` and `parquetutil.Create`, loads each, and reports file size and elapsed time. Uses `time.Since` where the Python used `time.time()` deltas.

- [ ] **Step 3: Build, check flags, verify, commit**

```bash
cd examples && go build ./... && go vet ./... && gofmt -l .
go run ./11-event-streams --help && go run ./12-format-comparison --help
cd .. && git add examples/11-event-streams examples/12-format-comparison
git commit -m "feat: port examples 11-12 to Go, fixing example 11's nonexistent API calls"
```

---

### Task 21: verify and run-all

**Files:**
- Create: `examples/verify/main.go`, `examples/run-all/main.go`, `examples/README.md`

**Ports:** `$PY/examples/verify.py` (252 lines), `run_all_examples.py` (433 lines), `examples/README.md`.

- [ ] **Step 1: Port verify**

Checks a TurboBulk installation: API reachability via `c.Models`, schema introspection via `c.ModelSchema`, and dry-run validation via `c.Validate`. The `--test-data` flag additionally exercises a real insert and delete.

Exit non-zero when any check fails, so it works as a CI smoke test.

- [ ] **Step 2: Port run-all**

Runs each example in sequence. The Python used `subprocess` to invoke sibling scripts; the Go version uses `os/exec` with `go run ./NN-name`, passing through `--url`, `--token`, and `--prefix`.

List the example directories explicitly in a slice, in numeric order, rather than globbing. An explicit list fails loudly when a directory is renamed, where a glob would silently skip it:

```go
var examples = []string{
	"01-hello-turbobulk",
	"02-device-inventory",
	"03-export-transform",
	"04-interface-bulk",
	"05-cable-connections",
	"06-gpu-datacenter-cabling",
	"07-post-hooks",
	"08-branching-workflow",
	"09-cached-exports",
	"10-validation-best-practices",
	"11-event-streams",
	"12-format-comparison",
}
```

Report a pass/fail summary at the end and exit non-zero if any example failed, matching `run_all_examples.py`.

- [ ] **Step 3: Write examples/README.md**

Port `$PY/examples/README.md`. Changes: prerequisites become Go 1.26.5 instead of Python 3.10+; the quick-start block becomes `go run ./01-hello-turbobulk` instead of `pip install -r requirements.txt` then `python 01_hello_turbobulk.py`; the progression table's filenames become the hyphenated directory names. There is no `requirements.txt` — the module handles dependencies.

Add example 08 to the progression table. The Python table at `examples/README.md` skips from 07 to 09, omitting `08_branching_workflow.py` even though the file exists; include it.

- [ ] **Step 4: Build everything and check flags**

```bash
cd examples
go build ./...
go vet ./...
gofmt -l .
go run ./verify --help
go run ./run-all --help
```
Expected: clean, and both print flags.

- [ ] **Step 5: Confirm all 14 binaries compile**

```bash
cd examples && go build -o /dev/null ./... && ls -d [0-9]*-* verify run-all | wc -l
```
Expected: `14`.

- [ ] **Step 6: Commit**

```bash
git add examples/verify examples/run-all examples/README.md
git commit -m "feat: port verify and run-all example harnesses to Go"
```

---

## Phase 4: Documentation and CI

### Task 22: README, CHANGELOG, SECURITY

**Files:**
- Create: `README.md`, `CHANGELOG.md`, `SECURITY.md`

**Ports:** `$PY/README.md` (257 lines), `$PY/CHANGELOG.md`, `$PY/SECURITY.md` (5 lines).

- [ ] **Step 1: Copy SECURITY.md unchanged**

```bash
cp /Users/dlanouette/code/netboxlabs/netbox-turbobulk-public/SECURITY.md SECURITY.md
```

It is five lines of language-agnostic policy. Read it after copying to confirm it names no Python specifics; if it does, adjust only those.

- [ ] **Step 2: Port CHANGELOG.md**

Copy `$PY/CHANGELOG.md` and add a new entry at the top:

```markdown
## [0.1.13] - 2026-08-05

### Changed

- **Rewritten in Go.** The client is now a Go library, `github.com/netboxlabs/turbobulk`, replacing the Python `turbobulk-client` package. The server API is unchanged.
- API surface is idiomatic Go: functional options in place of keyword arguments, `context.Context` on every call, typed response structs in place of dicts, and an `errors.Is`/`errors.As` hierarchy in place of exception classes. See the mapping table in `docs/client.md`.
- `verbose=True` is replaced by a progress callback, `WithProgress`. `turbobulk.LogProgress(os.Stdout)` reproduces the previous printed output.
- Parquet support moved to the examples module, so the library itself has no dependencies.

### Added

- `WaitForJob` is now public. The Python client had it only as the private `_wait_for_job`.

### Fixed

- Example 11 called `wait_for_job` and `delete_by_filter`, neither of which existed on the Python client. The Go port uses the public `WaitForJob` and implements cleanup with the export-then-delete-by-ID pattern; there is no delete-by-filter endpoint.
```

Note the existing changelog's newest entry is `[0.1.3]` while the package version is `0.1.13`. The Python repo is inconsistent here. Use `0.1.13` for the new entry to match `Version` in `turbobulk.go`, and leave the older entries untouched — rewriting release history is out of scope.

- [ ] **Step 3: Write README.md**

Port `$PY/README.md` section by section. Sections that are language-neutral and carry over with no change beyond prose touch-ups: Authentication (including the token table), Validation Modes, Foreign Key Columns, When to Use TurboBulk, Environment Variables, License, Support.

Sections that change:

**Title and intro** — "Go client library for the TurboBulk NetBox plugin".

**Installation:**

````markdown
```bash
go get github.com/netboxlabs/turbobulk
```

The library has no dependencies beyond the Go standard library. The examples are a
separate module and pull in a Parquet library; see [examples/](examples/).
````

**Quick Start** — replace the three Python blocks at `$PY/README.md:56-107` with Go:

````markdown
### Bulk Insert Sites

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/netboxlabs/turbobulk"
)

func main() {
	// Reads NETBOX_URL and NETBOX_TOKEN from the environment.
	c, err := turbobulk.New()
	if err != nil {
		log.Fatal(err)
	}

	// Write sites.jsonl.gz first — one JSON object per line, gzipped.
	res, err := c.Load(context.Background(), "dcim.site", "sites.jsonl.gz")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Inserted %d sites\n", res.Data.RowsInserted)
}
```

### Bulk Export Devices

```go
res, err := c.Export(ctx, "dcim.device")
if err != nil {
	log.Fatal(err)
}
fmt.Println("Exported to:", res.Path)

// With filters and a field subset:
res, err = c.Export(ctx, "dcim.device",
	turbobulk.WithFilters(map[string]any{"site_id": 1, "status": "active"}),
	turbobulk.WithFields("id", "name", "site_id", "device_type_id"),
)
```

### Validate Before Loading

```go
res, err := c.Validate(ctx, "dcim.site", "sites.jsonl.gz")
if err != nil {
	log.Fatal(err)
}
if res.Data.Valid {
	fmt.Println("Validation passed")
	if _, err := c.Load(ctx, "dcim.site", "sites.jsonl.gz"); err != nil {
		log.Fatal(err)
	}
} else {
	fmt.Println("Errors:", res.Data.Errors)
}
```
````

**API Overview table** — replace with the Go method names:

| Method | Description |
|--------|-------------|
| `c.Load(ctx, model, path, opts...)` | Bulk insert or upsert |
| `c.Delete(ctx, model, path, opts...)` | Bulk delete by key |
| `c.Export(ctx, model, opts...)` | Export to JSONL/Parquet |
| `c.Validate(ctx, model, path, opts...)` | Validate without committing |
| `c.Template(ctx, model, opts...)` | Get required fields |
| `c.Models(ctx)` | List available models |
| `c.WaitForJob(ctx, jobID, opts...)` | Poll a job to completion |

**Data Formats** — the JSONL block becomes Go using `encoding/json` and `compress/gzip`; the Parquet block becomes `parquet-go`, with a note that the examples module wraps this in `internal/parquetutil`.

**Error Handling** — replace the `try/except` block with:

````markdown
```go
res, err := c.Load(ctx, "dcim.site", "sites.jsonl.gz")
if err != nil {
	var jobErr *turbobulk.JobFailedError
	var authErr *turbobulk.AuthError
	switch {
	case errors.As(err, &jobErr):
		fmt.Println("Job failed:", jobErr)
		fmt.Printf("Details: %+v\n", jobErr.Result)
	case errors.As(err, &authErr):
		fmt.Println("Authentication problem:", authErr)
	case errors.Is(err, turbobulk.ErrTurboBulk):
		fmt.Println("Client error:", err)
	default:
		fmt.Println("Unexpected error:", err)
	}
}
```
````

**Examples table** — use the hyphenated directory names, and add `08-branching-workflow`, which the Python table omitted.

**Requirements** — "Go 1.26.5+" replaces "Python 3.10+". Keep the other three bullets.

**Documentation links** — "Client Library" becomes "Go Client Library".

- [ ] **Step 4: Check every link resolves**

```bash
grep -oE '\]\([^)#][^)]*\)' README.md | tr -d '](' | tr -d ')' | while read -r p; do
  case "$p" in http*) continue;; esac
  [ -e "$p" ] || echo "BROKEN: $p"
done
```
Expected: no output.

- [ ] **Step 5: Commit**

```bash
git add README.md CHANGELOG.md SECURITY.md
git commit -m "docs: port README, CHANGELOG, and SECURITY for the Go client"
```

---

### Task 23: The docs directory

**Files:**
- Create: `docs/index.md`, `docs/quickstart.md`, `docs/user-guide.md`, `docs/api-reference.md`, `docs/client.md`, `docs/branching.md`, `docs/troubleshooting.md`

**Ports:** the seven files in `$PY/docs/` (2,413 lines total).

Do not create `docs/superpowers/` content — that directory already holds this plan and the spec, and is not part of the shipped documentation.

- [ ] **Step 1: Port `docs/api-reference.md` (726 lines)**

This documents the server's HTTP API and is mostly language-neutral. Keep every `curl` example, every endpoint, every parameter table, and every response shape verbatim.

Three changes:
- The PyArrow schema example at `$PY/docs/api-reference.md:584-602` becomes the `parquet-go` equivalent, matching what `examples/internal/parquetutil` builds.
- The note at `:296` that "The Python client does not need this parameter" — referring to `?stream=true` — becomes "The Go client does not need this parameter"; it handles redirects natively too.
- Add a short paragraph under each major response shape naming the Go type that models it: `JobResult`, `JobData`, `ExportResult`, `ModelSchema`.

- [ ] **Step 2: Port `docs/client.md` (249 lines)**

This is the full client reference and needs the most rewriting. Structure it as:

1. Construction — `New` and the four client options, plus environment-variable fallback.
2. Every method, with its full signature, parameters, return type, and a worked example.
3. The complete option catalog — reuse the option-to-call-type matrix from Task 3 of this plan; readers benefit from knowing which options apply where.
4. Types — `JobResult`, `JobData`, `ExportResult`, `ModelSchema`, and the `Raw` escape hatch.
5. Errors — the sentinel, the five types, and `errors.Is`/`errors.As` usage.
6. Progress reporting — `WithProgress`, the `Progress` struct, and `LogProgress`.
7. **A Python-to-Go migration table.** Include the method-name mapping from the design spec verbatim, plus the parameter mappings: `verbose` → `WithProgress`, `wait` → `WithNoWait`, `timeout` → `WithPollTimeout`, `poll_interval` → `WithPollInterval`, `dispatch_events=None` → omit the option, `apply_save_hooks=None` → omit the option.

- [ ] **Step 3: Port `docs/user-guide.md` (644 lines)**

Keeps its structure and prose. Code blocks become Go; `pip install` becomes `go get`; method references use the Go names. The operational content — when to use TurboBulk, what gets bypassed, post-operation hooks, runbooks — is language-neutral and carries over.

- [ ] **Step 4: Port `docs/quickstart.md` (131 lines)**

Five-minute path: install with `go get`, set the two environment variables, write a JSONL file, load it, export it back. Every snippet must be complete, compilable Go — a quickstart that does not compile is worse than none.

- [ ] **Step 5: Port `docs/branching.md` (350 lines)**

The branching integration guide. Code blocks become Go using `WithBranch`. Keep the note that branch exports bypass the export cache.

- [ ] **Step 6: Port `docs/troubleshooting.md` (280 lines)**

Common errors and fixes. Update error-message examples to the Go client's wording — in particular the authentication section, whose v2-token hint text must match exactly what `errors.go` produces, and the "write operations are disabled" case, which is now an `*HTTPError` rather than an auth error.

Add an entry for a Go-specific stumble: passing an option to the wrong call is a compile error, not a runtime one, and the message names the missing interface method. Explain briefly, pointing at the option matrix in `docs/client.md`.

- [ ] **Step 7: Port `docs/index.md` (33 lines)**

Update the "Python Client" link to "Go Client" and check the quick-links table's targets.

- [ ] **Step 8: Verify no stray Python references remain**

```bash
grep -rniE '\bpython\b|\bpip\b|pyarrow|\.py\b|pytest|turbobulk_client' docs/ README.md \
  --exclude-dir=superpowers
```
Expected: only deliberate comparisons to the Python client — chiefly the migration table in `docs/client.md` and the changelog note. Review each hit; there should be no accidental leftovers.

- [ ] **Step 9: Verify internal links resolve**

```bash
for f in docs/*.md README.md; do
  grep -oE '\]\([^)#][^)]*\)' "$f" | tr -d '](' | tr -d ')' | while read -r p; do
    case "$p" in http*) continue;; esac
    d=$(dirname "$f")
    [ -e "$d/$p" ] || [ -e "$p" ] || echo "BROKEN in $f: $p"
  done
done
```
Expected: no output.

- [ ] **Step 10: Commit**

```bash
git add docs/index.md docs/quickstart.md docs/user-guide.md docs/api-reference.md \
        docs/client.md docs/branching.md docs/troubleshooting.md
git commit -m "docs: port the documentation set to Go"
```

---

### Task 24: CI workflow

**Files:**
- Create: `.github/workflows/ci.yml`

**Ports:** `$PY/.github/workflows/ci.yml`, replacing the Python matrix and the black/isort/mypy jobs.

The Python `version-consistency` job and its script are dropped — see the plan's Scope section.

- [ ] **Step 1: Write `.github/workflows/ci.yml`**

```yaml
name: CI

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

env:
  GO_VERSION: "1.26.5"

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-go@v5
        with:
          go-version: ${{ env.GO_VERSION }}

      - name: Test library
        run: go test -race -coverprofile=coverage.txt ./...

      - name: Test examples
        working-directory: examples
        run: go test -race ./...

  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-go@v5
        with:
          go-version: ${{ env.GO_VERSION }}

      - name: Build library
        run: go build ./...

      - name: Build examples
        working-directory: examples
        run: go build ./...

  lint:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-go@v5
        with:
          go-version: ${{ env.GO_VERSION }}

      - name: gofmt
        run: |
          unformatted=$(gofmt -l . )
          if [ -n "$unformatted" ]; then
            echo "These files are not gofmt-formatted:"
            echo "$unformatted"
            exit 1
          fi

      - name: go vet (library)
        run: go vet ./...

      - name: go vet (examples)
        working-directory: examples
        run: go vet ./...

      - uses: dominikh/staticcheck-action@v1
        with:
          version: latest
          install-go: false

  # Standalone so an unrelated lint failure cannot skip it. This is the job
  # that enforces the library's zero-dependency promise.
  dependencies:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-go@v5
        with:
          go-version: ${{ env.GO_VERSION }}

      - name: Library module has no dependencies
        run: |
          if grep -qE '^\s*require' go.mod; then
            echo "The root module must stay dependency-free, but go.mod has a require directive:"
            grep -nE '^\s*require' -A5 go.mod
            exit 1
          fi
          echo "OK: root go.mod declares no dependencies"

      - name: go mod tidy is a no-op (library)
        run: |
          go mod tidy
          git diff --exit-code go.mod go.sum || {
            echo "go mod tidy changed the library module; commit the result"
            exit 1
          }

      # Runs even when the check above fails -- that is exactly when you want
      # to know whether the examples module also drifted.
      - name: go mod tidy is a no-op (examples)
        if: ${{ !cancelled() }}
        working-directory: examples
        run: |
          go mod tidy
          git diff --exit-code go.mod go.sum || {
            echo "go mod tidy changed the examples module; commit the result"
            exit 1
          }

  license:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: LICENSE is unmodified
        run: |
          echo "03253d4817321bdfe19db4159555ea2bf3cddfb6c839e71926bb747c67096ba6  LICENSE" \
            | sha256sum --check --status || {
              echo "LICENSE has been modified; it must be byte-identical to the upstream file"
              exit 1
            }
          echo "OK: LICENSE checksum matches"
```

The `dependencies` and `license` jobs have no Python counterpart. They exist because two of this port's global constraints — zero root dependencies and an untouched LICENSE — are otherwise easy to violate silently.

- [ ] **Step 2: Validate the workflow parses**

```bash
python3 -c "import yaml,sys; yaml.safe_load(open('.github/workflows/ci.yml')); print('valid YAML')"
```

If PyYAML is unavailable, use `gh workflow view` after pushing, or any YAML linter. A syntax error here is invisible until the first push.

- [ ] **Step 3: Run the equivalent checks locally**

```bash
go build ./... && go test -race ./... && go vet ./... && gofmt -l .
grep -qE '^\s*require' go.mod && echo "FAIL: root has dependencies" || echo "OK: zero deps"
shasum -a 256 -c <<< "03253d4817321bdfe19db4159555ea2bf3cddfb6c839e71926bb747c67096ba6  LICENSE"
cd examples && go build ./... && go test -race ./... && go vet ./... && gofmt -l .
```
Expected: everything passes.

- [ ] **Step 4: Commit**

```bash
git add .github/workflows/ci.yml
git commit -m "ci: add Go build, test, lint, dependency, and license checks"
```

---

### Task 25: Final verification sweep

**Files:** none created. This task confirms the eight completion criteria from the spec.

- [ ] **Step 1: Build and test both modules**

```bash
go build ./... && go test -race ./... && go vet ./... && gofmt -l .
cd examples && go build ./... && go test -race ./... && go vet ./... && gofmt -l . && cd ..
```
Expected: all pass, no output from `gofmt -l`.

- [ ] **Step 2: Confirm the root module is dependency-free**

```bash
grep -E '^\s*require' go.mod && echo "FAIL" || echo "OK: no require directives"
```

- [ ] **Step 3: Confirm LICENSE is untouched**

```bash
shasum -a 256 LICENSE
# MUST be 03253d4817321bdfe19db4159555ea2bf3cddfb6c839e71926bb747c67096ba6
```

- [ ] **Step 4: Confirm all 34 Python test cases have Go counterparts**

Walk the table in the design spec's Testing section. For each of the nine Python test classes, name the Go test function covering each case. Write the result to `docs/superpowers/test-coverage-map.md` so the mapping is auditable rather than asserted.

- [ ] **Step 5: Confirm every public Python method has a Go counterpart**

Check each row of the method mapping table in the design spec against the actual Go source:

```bash
for m in Models ModelSchema Template Load Validate Delete Export CheckExportCache \
         JobStatus WaitForJob RESTGet RESTGetAll ContentTypeID; do
  grep -q "func (c \*Client) $m(" *.go && echo "OK   $m" || echo "MISSING $m"
done
```
Expected: 13 `OK` lines, no `MISSING`.

- [ ] **Step 6: Confirm all 14 example binaries build**

```bash
cd examples && go build ./... && ls -d [0-9]*-* verify run-all | wc -l
```
Expected: `14`.

- [ ] **Step 7: Confirm no stray Python references**

```bash
grep -rniE '\bpython\b|\bpip install\b|pyarrow|pytest|turbobulk_client' \
  --include='*.md' --include='*.go' --include='*.yml' . \
  | grep -v docs/superpowers/
```
Expected: only the deliberate migration references in `docs/client.md`, `CHANGELOG.md`, and the examples README. Review every hit.

- [ ] **Step 8: Confirm the exported API is documented**

```bash
go doc -all . | head -100
```
Every exported identifier should carry a doc comment beginning with its own name. Fix any that do not.

- [ ] **Step 9: Commit the coverage map**

```bash
git add docs/superpowers/test-coverage-map.md
git commit -m "docs: record the Python-to-Go test coverage mapping"
```

- [ ] **Step 10: Report**

Summarize for the user: what was ported, the three deliberate API divergences (progress callback, `WithNoWait`, presence-based tri-state options), the example-11 fix, and the two dropped items (`check_version_consistency.py` and its test). Note explicitly that the examples were verified by compilation and review only — no live NetBox instance was available.

---

## Divergences from the Python source, collected

Every intentional difference, in one place, for the final report:

| # | Divergence | Why |
|---|---|---|
| 1 | `verbose bool` → `WithProgress` callback | A library should not print to stdout. `LogProgress` reproduces the old output. |
| 2 | `wait bool` → `WithNoWait()` | Waiting stays the default; opting out reads better than `WithWait(false)`. |
| 3 | `dispatch_events`/`apply_save_hooks` tri-state → presence-based options | Keeps the three-way distinction without `*bool` in the API. |
| 4 | `get_*` prefixes dropped | Go naming convention. |
| 5 | `_wait_for_job` exported as `WaitForJob` | Useful publicly, and example 11 already assumed it existed. |
| 6 | Example 11's `delete_by_filter` reimplemented | No such server endpoint exists. |
| 7 | Example 11's `pending`-status guard dropped | Unreachable: `Load` polls to completion by default. |
| 8 | Parquet moved to the examples module | Keeps the library dependency-free. |
| 9 | `parquet_utils.py`'s FK schema columns gain `_id` | The Python helpers contradicted the README and the topology generator. |
| 10 | `generate_devices`'s unused `rack_ids` parameter dropped | Dead parameter, no caller. |
| 11 | `create_jsonl`'s implicit `with_suffix` replaced by an explicit path | No clean Go equivalent, and the implicit rewriting surprised callers. |
| 12 | `/tmp` hardcoding replaced by `os.TempDir()` | Portability. |
| 13 | `check_version_consistency.py` dropped | No Go equivalent of the pyproject/`__init__` version pair. |
| 14 | Examples README gains example 08 | The Python table omitted an example that exists. |
| 15 | CI gains `dependencies` and `license` jobs | Enforces two constraints that are otherwise easy to violate silently. |
