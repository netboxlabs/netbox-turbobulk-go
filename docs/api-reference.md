# TurboBulk API Reference

The HTTP API the Go client speaks. Everything here is language-neutral; the Go method that
wraps each endpoint is named alongside it, and the [Client Library](client.md) documents
those methods in full.

## Authentication

Every endpoint requires a NetBox API token in the `Authorization` header:

```
Authorization: Bearer nbt_<key>.<secret>    # v2 tokens
Authorization: Token <40-hex-characters>    # legacy v1 tokens
```

The Go client picks the scheme from the token's shape (`WithToken`). A rejected token is a
`401` (`403` on endpoints that allow anonymous reads) with `{"detail": "Invalid v2 token"}`;
the client returns `*AuthenticationError` with a `Hint` when a v1-shaped token was sent.

Base path: `/api/plugins/turbobulk/`.

## Models

### List available models — `Client.Models`

**GET** `/api/plugins/turbobulk/models/`

```json
[
  {
    "app_label": "dcim",
    "model_name": "device",
    "full_name": "dcim.device",
    "db_table": "dcim_device",
    "verbose_name": "device",
    "supports_custom_fields": true,
    "supports_tags": true,
    "export_only": false,
    "write_denied": false
  }
]
```

`export_only` marks private mapping tables (`dcim.portmapping`, `dcim.porttemplatemapping`)
that can be exported but not loaded. `write_denied` marks models the server refuses to
write for safety (`users.token`, core job and changelog tables). NetBox-private tables
(`dcim.cablepath`, `extras.cachedvalue`) are not listed at all.

### Get model schema — `Client.ModelSchema`

**GET** `/api/plugins/turbobulk/models/{app_label}.{model_name}/`

```json
{
  "app_label": "dcim",
  "model_name": "site",
  "db_table": "dcim_site",
  "verbose_name": "site",
  "primary_key_field": "id",
  "unique_constraints": [["name"], ["slug"]],
  "supports_custom_fields": true,
  "supports_tags": true,
  "write_denied": false,
  "jsonl_format_version": 1,
  "export_only_columns": [
    {"name": "_tags", "jsonl_type": "array", "array_item_type": "string", "jsonl_nullable": false, "description": "Tag slugs"}
  ],
  "fields": [
    {"name": "id", "type": "BigAutoField", "db_type": "bigint", "arrow_type": "int64", "jsonl_type": "integer",
     "nullable": false, "primary_key": true, "unique": true, "foreign_key": null, "choices": null, "max_length": null, "default": null},
    {"name": "name", "type": "CharField", "db_type": "varchar(100)", "arrow_type": "string", "jsonl_type": "string",
     "nullable": false, "primary_key": false, "unique": true, "foreign_key": null, "choices": null, "max_length": 100, "default": null},
    {"name": "status", "type": "CharField", "db_type": "varchar(50)", "arrow_type": "string", "jsonl_type": "string",
     "nullable": false, "primary_key": false, "unique": false, "foreign_key": null,
     "choices": ["planned", "staging", "active", "decommissioning", "retired"],
     "choice_labels": {"planned": "Planned", "active": "Active"}, "max_length": 50, "default": "active"},
    {"name": "region_id", "type": "ForeignKey", "db_type": "bigint", "arrow_type": "int64", "jsonl_type": "integer",
     "nullable": true, "jsonl_nullable": true, "primary_key": false, "unique": false, "foreign_key": "dcim.region",
     "choices": null, "max_length": null, "default": null}
  ]
}
```

Foreign keys are listed under their database column name (`region_id`), which is also the
column name to use in data files. `unique_constraints` lists candidate `conflict_fields`
for upserts.

**Unknown model:** `404` with a bare `{"error": "Model not found: dcim.nosuchmodel"}` (no
`error_type`). The list and write endpoints answer `400` with
`{"error": "...", "error_type": "model_not_found"}`; the client normalises both to
`APIError.ErrorType == ErrorTypeModelNotFound`.

## Bulk load — `Client.Load`, `Client.Validate`

**POST** `/api/plugins/turbobulk/load/` — `multipart/form-data`

| Parameter | Type | Required | Description | Go field |
|---|---|---|---|---|
| `model` | string | yes | `app_label.model_name` | `Model` |
| `file` | file | yes | JSONL, gzipped JSONL or Parquet | `DataPath` / `Data` + `Filename` |
| `format` | string | no | `auto` (default), `jsonl`, `parquet` | `Format` |
| `mode` | string | no | `insert` (default) or `upsert` | `Mode` |
| `conflict_fields` | repeated string | no | Columns that identify a row for upsert; default: primary key | `ConflictFields` |
| `conflict_constraint` | string | no | Named unique constraint (expression-based or partial indexes); overrides `conflict_fields` | `ConflictConstraint` |
| `validation_mode` | string | no | `none`, `auto` (default), `full` | `ValidationMode` |
| `dry_run` | boolean | no | Validate without committing (default `false`) | `DryRun` / `Validate` |
| `create_changelogs` | boolean | no | Generate ObjectChange records (default `true`) | `CreateChangelogs` |
| `dispatch_events` | boolean | no | Override the global event dispatch setting; omit to use it | `DispatchEvents` |
| `apply_save_hooks` | boolean | no | Replicate `save()` side effects as bulk SQL (default `false`) | `ApplySaveHooks` |
| `post_hooks` | JSON object (string) | no | `{"hook_name": true|false, ...}`; unnamed hooks keep their default | `PostHooks` |
| `branch` | string | no | netbox-branching branch name | `Branch` |

The Go client sends only the fields you set, so server defaults always apply to unset ones.

```bash
# Upsert on a natural key
curl -X POST -H "Authorization: Bearer $TOKEN" \
  -F "model=dcim.device" -F "mode=upsert" \
  -F "conflict_fields=name" -F "conflict_fields=site_id" \
  -F "file=@devices.jsonl.gz" \
  "$NETBOX_URL/api/plugins/turbobulk/load/"

# Dry run
curl -X POST -H "Authorization: Bearer $TOKEN" \
  -F "model=dcim.device" -F "dry_run=true" -F "file=@devices.jsonl.gz" \
  "$NETBOX_URL/api/plugins/turbobulk/load/"

# Upsert on a named constraint (expression-based / partial unique indexes)
curl -X POST -H "Authorization: Bearer $TOKEN" \
  -F "model=dcim.device" -F "mode=upsert" \
  -F "conflict_constraint=dcim_device_unique_name_site_tenant" \
  -F "file=@devices.jsonl.gz" \
  "$NETBOX_URL/api/plugins/turbobulk/load/"
```

```go
job, err := client.Load(ctx, turbobulk.LoadRequest{
	Model: "dcim.device", DataPath: "devices.jsonl.gz",
	Mode: turbobulk.ModeUpsert, ConflictConstraint: "dcim_device_unique_name_site_tenant",
})
```

> When `conflict_constraint` is given, `conflict_fields` is ignored. The constraint must
> exist on the target table (`SELECT conname FROM pg_constraint WHERE conrelid = 'dcim_device'::regclass`).

**Response:** `202 Accepted`

```json
{
  "job_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "pending",
  "status_url": "https://netbox.example.com/api/plugins/turbobulk/jobs/550e8400-.../",
  "message": "Bulk insert job submitted for dcim.device",
  "dry_run": false
}
```

**Completed load job `data`:**

```json
{
  "model": "dcim.device", "mode": "upsert", "branch": null, "dry_run": false,
  "rows_processed": 1000, "rows_inserted": 980, "rows_updated": 20,
  "tags_processed": 1000, "changelogs_created": 1000, "save_hooks_applied": 1000,
  "pre_validation": {"warnings": 0, "rules_run": []},
  "full_validation": {"passed": true},
  "post_hooks": {
    "fix_denormalized": {"reason": "not applicable", "skipped": true},
    "rebuild_search_index": {"success": true, "message": "Reindexed 1000 dcim.device objects", "reindexed": 1000}
  },
  "event_dispatch_job_id": "9e40723f-...",
  "errors": [],
  "duration_seconds": 3.2
}
```

Loads and deletes report operation-specific counters (`rows_inserted`, `rows_updated`,
`rows_deleted`, `rows_processed`); there is no `rows_affected`.

**Completed dry-run `data`:**

```json
{
  "model": "ipam.ipaddress", "mode": "insert", "dry_run": true,
  "valid": false, "rows": 3, "warnings": [],
  "errors": [
    {
      "message": "Pre-validation failed for ipam.ipaddress: 2 error(s) found",
      "error_type": "pre_validation",
      "validation_result": {
        "rules_run": ["ipaddress_network_broadcast", "ipaddress_vrf_uniqueness"],
        "violations": [
          {"row": "1", "rule": "ipaddress_network_broadcast", "message": "Cannot assign network address 10.0.0.0 (use a host address instead)", "severity": "error"},
          {"row": "3", "rule": "ipaddress_vrf_uniqueness", "message": "Duplicate IP address 10.0.0.10 in batch", "severity": "error"}
        ],
        "error_count": 2, "warning_count": 0
      }
    }
  ]
}
```

The Go client flattens `validation_result.violations` into one `Issue` per row in
`DryRunResult.Errors`. Database-level problems found during a dry run (a cidr with host
bits, a dangling foreign key) appear in `errors` as parsed error objects with their own
`error_type`.

## Bulk delete — `Client.Delete`

**POST** `/api/plugins/turbobulk/delete/` — `multipart/form-data`

| Parameter | Type | Required | Description | Go field |
|---|---|---|---|---|
| `model` | string | yes | Model identifier | `Model` |
| `file` | file | yes | Rows holding the key values (JSONL, gzipped JSONL or Parquet) | `DataPath` / `Data` |
| `format` | string | no | `auto`, `jsonl`, `parquet` | `Format` |
| `key_fields` | repeated string | no | Columns identifying rows; default: primary key | `KeyFields` |
| `cascade_nullable_fks` | boolean | no | Null out nullable FKs pointing at the rows first (default `true`) | `CascadeNullableFKs` |
| `dry_run` | boolean | no | Count without deleting | `DryRun` |
| `create_changelogs` | boolean | no | ObjectChange records (default `true`) | `CreateChangelogs` |
| `dispatch_events` | boolean | no | Override global event dispatch | `DispatchEvents` |
| `post_hooks` | JSON object (string) | no | Hook configuration | `PostHooks` |
| `branch` | string | no | Branch name | `Branch` |

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" \
  -F "model=dcim.device" -F "key_fields=name" -F "key_fields=site_id" \
  -F "cascade_nullable_fks=true" -F "file=@delete_keys.jsonl.gz" \
  "$NETBOX_URL/api/plugins/turbobulk/delete/"
```

**Completed delete job `data`:**

```json
{
  "model": "dcim.rack", "branch": null, "dry_run": false,
  "rows_processed": 1, "rows_deleted": 1, "fks_nullified": 3,
  "changelogs_created": 1, "post_hooks": {"...": "..."}, "errors": []
}
```

**Dry run `data`:** `{"valid": true, "rows": 500, "fks_would_nullify": 25, "warnings": []}`.

A row still referenced through a non-nullable foreign key fails the job with
`error_type: "foreign_key"`; nothing is deleted. Rows without the key column match nothing
and the job completes with `rows_deleted: 0` (the `error_on_empty_delete` server guardrail
turns that into a failure).

## Bulk export — `Client.Export`, `Client.CheckExportCache`

**POST** `/api/plugins/turbobulk/export/` — `application/json`

The server caches export files per request shape. When an identical export exists and the
model's data has not changed, it answers `200` with the cached file's location instead of
`202` with a new job.

| Parameter | Type | Required | Description | Go field |
|---|---|---|---|---|
| `model` | string | yes | Model identifier | `Model` |
| `filters` | object | no | Django ORM lookups: `{"site__slug": "ams1", "name__startswith": "edge-"}` | `Filters` |
| `fields` | array | no | Columns to export; default all | `Fields` |
| `include_custom_fields` | boolean | no | `custom_field_data` column (default `true`) | `IncludeCustomFields` |
| `include_tags` | boolean | no | `_tags` column (default `true`) | `IncludeTags` |
| `format` | string | no | `jsonl` (default, gzipped) or `parquet` | `Format` |
| `branch` | string | no | Export from a branch schema (bypasses cache) | `Branch` |
| `force_refresh` | boolean | no | Ignore the cache and regenerate | `ForceRefresh` |
| `check_cache_only` | boolean | no | Report cache status; never create a job | `CheckExportCache` |
| `client_cache_key` | string | no | `cache_key` of the copy the client holds | `ClientCacheKey` |
| `client_cache_version` | string | no | `cache_version` of that copy | `ClientCacheVersion` |

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"model": "dcim.device", "filters": {"site__slug": "ams1"}, "fields": ["id", "name", "site_id", "status"]}' \
  "$NETBOX_URL/api/plugins/turbobulk/export/"
```

**Cache miss — `202 Accepted`**

```json
{
  "job_id": "550e8400-e29b-41d4-a716-446655440002",
  "status": "pending",
  "cached": false,
  "status_url": ".../api/plugins/turbobulk/jobs/550e8400-.../",
  "message": "Bulk export job submitted for dcim.device"
}
```

The completed job's `data` carries `rows_exported`, `file_path`, `file_size_bytes`,
`cache_stored`, `cache_key` and `cache_version`; the job document's top-level
`download_url` points at `/api/plugins/turbobulk/jobs/{job_id}/download/`.

**Cache hit — `200 OK`**

```json
{
  "status": "completed",
  "cached": true,
  "cache_key": "9b0056cff7a5...",
  "cache_version": "1795550244098471",
  "cache_created_at": "2026-11-24T10:00:00Z",
  "download_url": "/api/plugins/turbobulk/cache/9b0056cff7a5.../download/",
  "file_size_bytes": 524288,
  "row_count": 1000,
  "model": "dcim.device"
}
```

**Client copy current — `304 Not Modified`**

Only when `client_cache_key` **and** `client_cache_version` both match the current, valid
cache entry: `{"message": "Client cache is current"}` and no body to download.

`cache_key` names the *request* (model, filters, fields, options, format and the caller's
authorisation scope) and does not change when the entry is rebuilt; `cache_version` names
one *build*. Persist both with your copy of the file. A `client_cache_key` without a version
gets a normal cached `200` (a re-download), never a `304`, so a stale copy can never be
reported as current. Servers predating `cache_version` ignore `client_cache_version` and
return a `304` on the key alone; the Go client sends the version only when it has one.

**Check cache only, miss — `200 OK`**

```json
{"cached": false, "data_changed": true, "message": "Cache invalidated or not found, call again to generate"}
```

**Errors:** an unknown filter *field* is only detected when the job builds its queryset,
so it fails the job (`Cannot resolve keyword 'x' into field. Choices are: ...`). Filters on
denied sensitive columns (for example `users.token.key`) are rejected up front with
`400 {"error": ..., "error_type": "invalid_filter"}`.

### Download an export — `Client.Download`, `Client.DownloadJob`

**GET** `/api/plugins/turbobulk/jobs/{job_id}/download/`
**GET** `/api/plugins/turbobulk/cache/{cache_key}/download/`

| Storage | Default response | With `Accept: application/json` (and no `*/*`) | With `?stream=true` |
|---|---|---|---|
| Local | `200`, file body, `Content-Disposition: attachment; filename="export_<id>.jsonl.gz"` | same | same |
| Cloud (S3/GCS/Azure) | `302` to a presigned URL | `200 {"download_url": "https://..."}` | `200`, streamed through NetBox |

Follow redirects **without** the NetBox token; presigned URLs carry their own credentials.
The Go client does this, follows the JSON envelope too, bounds the hop count, and writes
files atomically.

## Job status — `Client.GetJob`, `Client.WaitForJob`

**GET** `/api/plugins/turbobulk/jobs/{job_id}/`

```json
{
  "job_id": "550e8400-e29b-41d4-a716-446655440000",
  "name": "Bulk Load",
  "status": "completed",
  "created": "2026-11-24T10:00:00Z",
  "started": "2026-11-24T10:00:01Z",
  "completed": "2026-11-24T10:00:15Z",
  "user": "svc-inventory",
  "data": {"model": "dcim.device", "mode": "insert", "rows_processed": 10000, "rows_inserted": 10000, "tags_processed": 5000, "post_hooks": {"...": "..."}},
  "error": "",
  "duration_seconds": 14.5,
  "download_url": null
}
```

`status` is one of `pending`, `scheduled`, `running`, `completed`, `errored`, `failed`.
Jobs that raised end in `errored` with the exception text in `error`; TurboBulk's handled
failures may use `failed`. Both are terminal failures.

**Failed job:**

```json
{
  "job_id": "...", "name": "Bulk Load", "status": "errored",
  "error": "BulkOperationError: Foreign key violation",
  "data": {
    "model": "dcim.device", "mode": "insert", "success": false, "rows_processed": 500,
    "error": {
      "error_type": "foreign_key",
      "message": "Foreign key violation: site_id=999 references a dcim_site that does not exist",
      "column": "site_id",
      "value": "999",
      "referenced_table": "dcim_site",
      "suggestion": "Ensure referenced site exists before inserting"
    }
  },
  "duration_seconds": 1.2
}
```

The Go client exposes `data.error` as `JobFailedError.Issue()`.

Unknown or malformed job ids return `404`.

## Post hooks

Per request, as a JSON object in the `post_hooks` form field:

```json
{"fix_denormalized": true, "rebuild_search_index": true, "fix_counters": true, "rebuild_cable_paths": false}
```

| Hook | Default | Description |
|---|---|---|
| `fix_denormalized` | true | Sync denormalised site/location/rack fields on components |
| `rebuild_search_index` | true | Re-cache the search index for the touched objects |
| `rebuild_cable_paths` | true | Recalculate cable path traces |
| `fix_counters` | true | Update counter cache fields |
| `fix_cable_links` | true | Denormalise cable link columns on terminations |

Each hook reports in the job's `data.post_hooks` as `{"success": true, "message": ...}`,
`{"skipped": true, "reason": "not applicable"}` or `{"success": false, "error": ...}`.

## Error responses

### Request validation — `400`

```json
{"model": ["Model must be in format 'app_label.model_name'"]}
```

DRF field errors; the Go client joins them into `APIError.Message` and keeps the raw map in
`APIError.Fields`.

### Model not found — `400` (list/load/delete/export) or `404` (schema endpoint)

```json
{"error": "Model not found: dcim.nonexistent", "error_type": "model_not_found"}
```

### Export-only / write-denied model — `400`

```json
{"error": "Model dcim.portmapping is export-only", "error_type": "model_export_only"}
{"error": "Model users.token cannot be written by TurboBulk", "error_type": "model_write_denied"}
```

### Authentication — `401` / `403`

```json
{"detail": "Invalid v2 token"}
```

### Permission denied — `403`

```json
{"detail": "User lacks permission: dcim.add_device"}
{"detail": "This API token is read-only (write_enabled=False) and cannot perform bulk write operations."}
```

Or when writes are disabled at the plugin level (load/delete only):

```json
{"detail": "TurboBulk write operations are disabled. Set 'enable_writes' to True in PLUGINS_CONFIG to enable."}
```

Row-level ObjectPermission constraints are enforced inside the job: a batch containing rows
outside the user's constraints fails as a whole with a permission error in `data.error`.

### File too large — `413`

```json
{"error_type": "file_size_exceeded", "message": "File size (2000000000 bytes) exceeds maximum allowed size (1073741824 bytes)", "file_size": 2000000000, "max_size": 1073741824}
```

### Job not found — `404`

```json
{"detail": "No Job matches the given query."}
```

## Data format requirements

### JSONL

One JSON object per line; gzip (`.jsonl.gz`) recommended. Detected from extension or content.

```json
{"name": "device-001", "site_id": 1, "device_type_id": 7, "role_id": 3, "status": "active", "_tags": ["imported"]}
{"name": "device-002", "site_id": 1, "device_type_id": 7, "role_id": 3, "status": "active", "custom_field_data": {"owner": "netops"}}
```

### Parquet

Columnar, compressed, typed. Roughly 25–50% faster to ingest than JSONL; gzipped JSONL
files are 40–60% smaller.

### Field type mapping

| Django field | JSONL type | Parquet / Arrow type |
|---|---|---|
| BigAutoField, BigIntegerField | integer | int64 |
| IntegerField | integer | int32 |
| CharField, TextField, SlugField | string | string |
| BooleanField | boolean | bool |
| DateField | string (ISO 8601) | date32 |
| DateTimeField | string (ISO 8601) | timestamp |
| FloatField | number | float64 |
| DecimalField | string or number | decimal128 |
| ForeignKey | integer (related pk) | int64 |
| JSONField | object | string (serialised JSON) |
| ArrayField | array | list |

The schema endpoint reports `jsonl_type`, `arrow_type` and `db_type` per field.

### Special columns

| Column | Load | Export |
|---|---|---|
| `custom_field_data` | JSON object (JSONL) or JSON string (Parquet) | JSON **string** in both formats |
| `_tags` | list of tag slugs (`["a", "b"]`) | list of tag slugs |

### Example Go struct

```go
// Foreign keys use the _id column name.
type device struct {
	Name            string         `json:"name"            parquet:"name"`
	SiteID          int64          `json:"site_id"         parquet:"site_id"`
	DeviceTypeID    int64          `json:"device_type_id"  parquet:"device_type_id"`
	RoleID          int64          `json:"role_id"         parquet:"role_id"`
	Status          string         `json:"status"          parquet:"status"`
	Serial          string         `json:"serial"          parquet:"serial"`
	CustomFieldData map[string]any `json:"custom_field_data,omitempty" parquet:"-"`
	Tags            []string       `json:"_tags,omitempty" parquet:"_tags,list"`
}
```

## Changelog support

| Operation | Action | `prechange_data` | `postchange_data` |
|---|---|---|---|
| Insert | `create` | null | full row |
| Upsert (existing row) | `update` | original row | updated row |
| Delete | `delete` | full row | null |

Disable with `create_changelogs=false` for migrations, very large imports, or test data.
Completed jobs report `changelogs_created`.

## NetBox Branching

Pass `branch=<name>` on load, delete and export. The server validates that the branch exists
and is `ready`, runs the operation in the branch schema, writes ObjectChange and ChangeDiff
records there, and skips event dispatch (`event_dispatch_skipped` in the job data; events
fire at merge).

Errors: `400 {"branch": ["Branch 'x' not found"]}`,
`400 {"branch": ["Branch 'x' is not in READY state (status: provisioning)"]}`,
`400 {"branch": ["netbox-branching plugin not installed"]}`.

See the [Branching guide](branching.md).
