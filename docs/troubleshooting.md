# Troubleshooting

Common errors, what they mean, and how to resolve them, from the Go client's point of view.
Server behaviour is the same for every client; the error types are this client's.

## First, read the error type

```go
job, err := client.Load(ctx, req)
var jobErr *turbobulk.JobFailedError
var validation *turbobulk.ValidationError
var apiErr *turbobulk.APIError
var authErr *turbobulk.AuthenticationError
var connErr *turbobulk.ConnectionError
switch {
case errors.As(err, &jobErr):        // the job ran and failed: jobErr.Issue() has the diagnosis
case errors.As(err, &validation):    // a dry run found bad rows: validation.Errors
case errors.Is(err, turbobulk.ErrWritesDisabled):
case errors.Is(err, turbobulk.ErrPermissionDenied):
case errors.As(err, &authErr):       // bad token: authErr.Hint
case errors.As(err, &apiErr):        // 4xx/5xx before a job ran: apiErr.ErrorType, apiErr.Message
case errors.Is(err, turbobulk.ErrTimeout):
case errors.As(err, &connErr):       // network: connErr.Err, connErr.Attempts
}
```

`*JobFailedError` means the server accepted the request and the job failed while running:
the structured diagnosis is in `Issue()`. `*ValidationError` only comes from
`DryRunResult.Err()`: the data is invalid, nothing was written, and `Errors` lists one row
per finding. `*APIError` means the request was rejected before a job existed.

## Common errors

### Foreign key errors

| Error | Cause | Resolution |
|---|---|---|
| `FK value=0`, NOT NULL on `site_id` | Wrong column name (`site` instead of `site_id`) | Use `_id` columns; `Field.ColumnName()` and `Template` give the right names |
| `error_type: foreign_key` — `site_id=999 references a dcim_site that does not exist` | Referenced object missing | Load parents first; resolve ids with `RESTList` or an export |

```go
// WRONG
row := map[string]any{"name": "d1", "site": 123}
// CORRECT
row := map[string]any{"name": "d1", "site_id": 123}
```

A dry run catches dangling foreign keys before anything is written:

```go
res, _ := client.Validate(ctx, turbobulk.LoadRequest{Model: "dcim.device", DataPath: path})
for _, issue := range res.Errors {
	fmt.Println(issue) // "foreign_key: ... (region_id=999)"
}
```

### Unique constraint errors

| Error | Cause | Resolution |
|---|---|---|
| `error_type: unique` — `duplicate key value violates unique constraint "dcim_site_slug_key"` | Row already exists, or duplicated in the file | Deduplicate, or upsert |

```go
var jobErr *turbobulk.JobFailedError
if errors.As(err, &jobErr) && jobErr.ErrorType() == turbobulk.ErrorTypeUnique {
	fmt.Println(jobErr.Issue().Suggestion) // "Use upsert mode to update existing rows"
}

// Upsert on the natural key instead of inserting
job, err := client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: path, Mode: turbobulk.ModeUpsert, ConflictFields: []string{"slug"}})
```

### Schema errors

| Error | Cause | Resolution |
|---|---|---|
| Unknown column / schema mismatch | Columns do not match the model | Regenerate from `ModelSchema` |
| `error_type: not_null` | Required column missing | `Template(ctx, model, false)` lists required columns |
| `error_type: string_too_long` | Value exceeds `max_length` | Truncate; `Field.MaxLength` has the limit |
| `error_type: check` / `data_type` | Bad value or type (e.g. text in an integer column) | Compare with `Field.JSONLType` and `Field.Choices` |
| `invalid cidr value: "10.0.0.5/24"` (`error_type: unexpected`) | Host bits set in a prefix | Send network addresses (`10.0.0.0/24`); PostgreSQL rejects this before any rule runs |

```go
schema, _ := client.ModelSchema(ctx, "dcim.device")
for _, f := range schema.Fields {
	fmt.Printf("%-20s %-8s required=%v choices=%v\n", f.ColumnName(), f.JSONLType, f.Required(), f.Choices)
}
```

### Pre-validation findings

With `ValidationAuto` (the default), IPAM rules run before the merge:

| Rule | Cause | Resolution |
|---|---|---|
| `ipaddress_network_broadcast` | Network or broadcast address used as a host | Use a host address (`10.0.0.1/24`, not `10.0.0.0/24`) |
| `ipaddress_vrf_uniqueness` | Duplicate IP in the batch, or in a VRF enforcing uniqueness | Deduplicate or change VRF |
| `prefix_network_portion` | Wrong network portion | Use the network address |
| `prefix_vrf_uniqueness` | Duplicate prefix in a VRF enforcing uniqueness | Deduplicate or change VRF |

In a dry run they arrive as one `Issue` per row:

```go
for _, issue := range res.Errors {
	row, _ := issue.RowNumber()
	fmt.Printf("row %d rule %s: %s\n", row, issue.Rule, issue.Message)
}
```

In a real load they fail the job before any write.

### Permission errors

| Error | Cause | Resolution |
|---|---|---|
| `ErrPermissionDenied` — `User lacks permission: dcim.add_device` | Missing model permission | Request it from your administrator |
| `ErrPermissionDenied` — `This API token is read-only (write_enabled=False)` | Token cannot write | Create a write-enabled token |
| `ErrWritesDisabled` — `TurboBulk write operations are disabled` | Server has `enable_writes: False` | Ask your administrator to enable writes; exports still work |
| `*JobFailedError` mentioning permission | ObjectPermission constraints exclude some rows | Keep every row inside the constraint; the batch is atomic |

Required permissions: insert `add`; upsert `add` + `change`; delete `delete`; export `view`.

### Authentication errors

| Error | Cause | Resolution |
|---|---|---|
| `*AuthenticationError` — `Invalid v2 token` | Wrong or revoked token | Check `NETBOX_TOKEN` |
| `*AuthenticationError` with `Hint` | A 40-character legacy token was sent | The client already uses `Token` for v1 shapes; the hint explains how to mint a v2 token |
| `Invalid authorization header: Could not parse key from v2 token` | Truncated `nbt_` token | Copy the whole `nbt_<key>.<secret>` value |

NetBox answers `403` (not `401`) to a bad token on endpoints that allow anonymous reads;
the client classifies both as `ErrAuthentication`.

### File upload errors

| Error | Cause | Resolution |
|---|---|---|
| `413` `error_type: file_size_exceeded` | Above the server limit (1 GB default) | Split the file; the client never retries uploads |
| `error_type: file_upload` | Unreadable upload | Check the file and `Format` |
| `*JobFailedError` — `Invalid JSON on line 2` | Malformed JSONL | Validate locally with `ReadJSONL` |
| `Invalid Parquet file` | Corrupt or not Parquet | `parquet.ReadFile` fails fast on a bad footer |

```go
if _, err := turbobulk.ReadJSONL[map[string]any](path); err != nil {
	log.Fatalf("file is not valid JSONL: %v", err)
}
```

### Branch errors

| Error | Cause | Resolution |
|---|---|---|
| `400` — `Branch 'x' not found` | No such branch | Create it; check spelling |
| `400` — `Branch 'x' is not in READY state` | Provisioning/merging | Poll until `ready` |
| `400` — `netbox-branching plugin not installed` | Not enabled | Contact support |

See [Branching — Troubleshooting](branching.md#troubleshooting).

### Job errors

| Error | Cause | Resolution |
|---|---|---|
| `ErrTimeout` from `Load`/`WaitForJob` | Job still running after `Timeout` (1h default) | Raise `Timeout`, or `NoWait` + `GetJob` later; the job keeps running |
| `*APIError` `404` from `GetJob` | Wrong job id | Use the id from the submission |
| Job stuck in `pending` | No RQ worker | Contact support / your administrator |
| `status: errored`, `error: "..."` | Server exception | `jobErr.Issue()` and `jobErr.Job.Error` |

### Connection and timeout errors

| Error | Cause | Resolution |
|---|---|---|
| `*ConnectionError` wrapping `context.DeadlineExceeded` | One request exceeded its timeout | `WithRequestTimeout` (JSON calls), `WithUploadTimeout` (loads), `WithDownloadTimeout` (exports) |
| `*ConnectionError` after N attempts | Network or 5xx failures exhausted retries | Check connectivity; tune `WithRetry` |
| `WaitForJob` fails with a transport error | Status endpoint unreachable longer than the grace period | Raise `WithPollFailureGrace` |
| `unsupported protocol scheme` | Base URL without `https://` | Fix `NETBOX_URL` |

Uploads are never retried (a retried multipart body could double-write). Everything
idempotent is retried on `429`/`502`/`503`/`504` and transport errors.

## Debugging workflow

1. **Read the job.** `jobErr.Job.Data.Raw` is the complete server payload, including fields
   this client does not model; `jobErr.Job.Error` is the exception text.

   ```bash
   curl -H "Authorization: Bearer $TOKEN" "$NETBOX_URL/api/plugins/turbobulk/jobs/$JOB_ID/" | jq .
   ```

2. **Dry-run.** `Validate` performs schema, foreign key, unique and NOT NULL checks and the
   pre-validation rules without committing.

3. **Inspect the file locally.** `ReadJSONL` for JSONL, `parquet.ReadFile` for Parquet.
   Check nulls in required columns and that foreign keys are integers.

4. **Verify connectivity and permissions.** `client.Models(ctx)` needs only a valid token;
   `client.ModelSchema(ctx, model)` confirms the model name.

5. **Turn on logging and progress.**

   ```go
   client, _ := turbobulk.New(
   	turbobulk.WithLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))),
   	turbobulk.WithProgress(turbobulk.LogProgress(os.Stderr)),
   )
   ```

## Performance issues

| Symptom | Cause | Solution |
|---|---|---|
| Import slower than expected | Changelogs, events, search reindex | `CreateChangelogs: turbobulk.Bool(false)`, `DispatchEvents: turbobulk.Bool(false)`, disable `rebuild_search_index` if you reindex afterwards |
| Very large files | Processing overhead per job | 100K–500K rows per file |
| Timeouts | Job longer than `Timeout` | Raise it or split the data |
| Slow Parquet writes | Default row groups | `parquet.WithRowGroupRows`, `parquet.WithCompression(parquet.Snappy)` |

### Export cache issues

| Symptom | Cause | Solution |
|---|---|---|
| Always a fresh export | Data changed since the last one | Expected: any change to the model invalidates its cache entries |
| Filtered export never cached | Server defect TRB-47 (row-count check compares the model total to the filtered count) | Works, just runs a job each time; fixed in a future server release |
| Want a fresh export | — | `ForceRefresh: true` |
| Want to know if anything changed | — | `CheckExportCache`, or send `ClientCacheKey` + `ClientCacheVersion` for a `304` |

## Understanding error messages

Failed jobs carry a parsed PostgreSQL diagnosis:

```json
{
  "error_type": "foreign_key",
  "message": "Foreign key violation: site_id=999 references a dcim_site that does not exist",
  "column": "site_id",
  "value": "999",
  "referenced_table": "dcim_site",
  "suggestion": "Ensure that the referenced site exists before inserting"
}
```

| `error_type` | Constant | Meaning |
|---|---|---|
| `foreign_key` | `ErrorTypeForeignKey` | Referenced object does not exist |
| `unique` | `ErrorTypeUnique` | Duplicate key |
| `not_null` | `ErrorTypeNotNull` | Required field missing |
| `check` | `ErrorTypeCheck` | Check constraint failed |
| `exclusion` | `ErrorTypeExclusion` | Exclusion constraint failed |
| `data_type` | `ErrorTypeDataType` | Wrong type for a column |
| `string_too_long` | `ErrorTypeStringTooLong` | Exceeds `max_length` |
| `pre_validation` | `ErrorTypePreValidation` | A pre-validation rule fired |
| `permission_denied` | `ErrorTypePermissionDenied` | Row-level permission failure |
| `model_not_found`, `model_export_only`, `model_write_denied` | `ErrorTypeModelNotFound`, … | Bad or unwritable model |
| `invalid_filter` | `ErrorTypeInvalidFilter` | Denied export filter |
| `file_size_exceeded`, `file_upload` | `ErrorTypeFileSizeExceeded`, `ErrorTypeFileUpload` | Upload problems |
| `writes_disabled` | `ErrorTypeWritesDisabled` | Synthesised by the client for the `enable_writes: False` 403 |
| `unknown` | `ErrorTypeUnknown` | Unclassified database error |

## Transaction safety

Operations are atomic: if any row fails, the whole job rolls back. No partial data is
committed, NetBox stays consistent, and you can retry after fixing the input. Dry runs
never write.

## Known server defects

Observed on TurboBulk 0.4.x while building this client; each is tracked in Linear and
handled in the e2e suite so it stays visible until fixed.

| Ticket | Symptom | Workaround |
|---|---|---|
| TRB-47 | Filtered exports are never served from cache (the delete-detection row count compares the model total with the filtered count) | Unfiltered exports cache normally; filtered ones still work, they just always run a job |
| TRB-48 | Delete dry runs fail with `TransactionManagementError` (result written after the rollback marker inside the atomic block) | Use a load dry run for validation; for deletes, count with `RESTGet` or export first |
| TRB-49 | `ValidationFull` validates nothing on plain inserts (the staging table has no primary keys yet); upserts by primary key are validated. Per-row full-validation errors are not returned | Dry-run + REST spot check for inserts; `ValidationFull` on upserts |

## Getting help

1. Check the job (`jobErr.Job.Data.Raw`): the error usually explains itself.
2. Dry-run the file.
3. Confirm permissions and that the token is write-enabled.
4. Verify foreign keys exist.

For issues you cannot resolve, contact NetBox Labs support with the job id, the error
message, the model schema or your row struct (not the data), the client version
(`turbobulk.Version`) and steps to reproduce.
