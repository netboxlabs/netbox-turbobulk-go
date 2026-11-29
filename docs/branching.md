# NetBox Branching Integration

TurboBulk integrates with [netbox-branching](https://github.com/netboxlabs/netbox-branching)
so large data changes can be staged in isolation, reviewed, and merged. The Go client passes
a branch name on any load, delete or export; branch lifecycle calls go through the branching
plugin's REST API using the client's REST helpers.

## Overview

NetBox Branching gives NetBox data a Git-like workflow: create a branch, change things,
review the diff, merge. TurboBulk adds high-throughput bulk operations inside a branch.

**Key benefits**

- Load thousands of objects for review before they reach production
- Isolated testing of bulk changes
- Conflict detection against main
- Audit trail preserved through the merge
- Rollback by deleting the branch

## Prerequisites

- **netbox-branching enabled** on your NetBox Cloud or Enterprise instance (contact
  NetBox Labs support if it is not)
- **API token** with permissions on the target models *and* on branches

## Quick start

### 1. Create a branch and wait for it

```go
type branch struct {
	ID       int    `json:"id"`
	Name     string `json:"name"`
	SchemaID string `json:"schema_id"`
	Status   struct {
		Value string `json:"value"`
	} `json:"status"`
}

var br branch
err := client.RESTPost(ctx, "/api/plugins/branching/branches/",
	map[string]any{"name": "datacenter-migration", "description": "Migrating DC1 to DC2"}, &br)
if err != nil {
	return err
}
for br.Status.Value != "ready" {
	if br.Status.Value == "failed" {
		return fmt.Errorf("branch %s failed to provision", br.Name)
	}
	time.Sleep(2 * time.Second)
	if err := client.RESTGet(ctx, fmt.Sprintf("/api/plugins/branching/branches/%d/", br.ID), nil, &br); err != nil {
		return err
	}
}
```

Provisioning copies the branchable tables into a new schema; on a large instance it can take
a minute or more.

### 2. Bulk load into the branch

```go
job, err := client.Load(ctx, turbobulk.LoadRequest{
	Model:    "dcim.device",
	DataPath: "devices.jsonl.gz",
	Branch:   br.Name,
	Progress: turbobulk.LogProgress(os.Stdout),
})
fmt.Printf("%d rows in branch %s\n", job.Data.RowsInserted, job.Data.Branch)
```

### 3. Review

Open the branch in the NetBox UI to see every created, modified and deleted object, the
diff, and conflicts with main. From code, read branch data by sending netbox-branching's
`X-NetBox-Branch: <schema_id>` header on ordinary REST calls, or export from the branch
(below).

### 4. Merge

```go
err := client.RESTPost(ctx, fmt.Sprintf("/api/plugins/branching/branches/%d/merge/", br.ID), map[string]any{"commit": true}, nil)
// then poll until br.Status.Value == "merged"
```

The [branching example](../examples/branching/main.go) runs this whole flow end to end.

## How it works

### Schema routing

When `Branch` is set, TurboBulk:

1. **Validates the branch** exists and is `ready` (a `400` `*APIError` otherwise)
2. **Activates the branch context** so the job's connection resolves tables in the branch schema
3. **Runs the operation** there, isolated from main
4. **Generates ChangeDiffs** for conflict detection and the merge UI

Post-operation hooks (denormalisation, counters, cable links, cable paths, search reindex)
run inside the branch too; main rows are never touched by a branch-scoped operation.

### ObjectChange records

Changelog entries are written in the branch schema. They are visible when viewing the
branch, survive the merge, and give the full history of what the bulk operation did.

### Events and webhooks

Branch-scoped operations do **not** dispatch events at load time, even with
`DispatchEvents: turbobulk.Bool(true)`. The job records this in
`job.Data.EventDispatchNote` (the server's `event_dispatch_skipped` field) and leaves
`EventDispatchJobID` empty. Events fire when the branch is **merged**: netbox-branching
replays the branch changelog into main through the standard event pipeline. Loading into a
branch stages changes; merging makes them real and notifies consumers.

### Change tracking and conflict detection

Every created, updated or deleted object is recorded with its original and new state; that
powers the branch comparison UI. After generating ChangeDiffs, TurboBulk flags conflicts
when an object you modified or deleted in the branch was also modified in main, or when a
created object collides with a unique constraint in main.

## Supported operations

### Insert

```go
job, err := client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.device", DataPath: "devices.jsonl.gz", Branch: "my-branch"})
```

ChangeDiffs are created with `action=create`.

### Upsert

```go
job, err := client.Load(ctx, turbobulk.LoadRequest{
	Model: "dcim.device", DataPath: "devices.jsonl.gz", Branch: "my-branch",
	Mode: turbobulk.ModeUpsert, ConflictFields: []string{"name", "site_id"},
})
```

`action=create` for new objects, `action=update` (with original data) for modified ones.

### Delete

```go
job, err := client.Delete(ctx, turbobulk.DeleteRequest{Model: "dcim.device", DataPath: "device_ids.jsonl.gz", Branch: "my-branch"})
```

`action=delete` with the original data. Keys in the file are branch-side ids; read them from
the branch (REST with the branch header, or a branch export).

### Export

```go
export, err := client.Export(ctx, turbobulk.ExportRequest{
	Model: "ipam.ipaddress", Branch: "my-branch", IncludeTags: turbobulk.Bool(true),
	Filters: map[string]any{"status": "reserved"},
})
```

Rows, tags and custom fields come from the **branch schema**, exactly as the branch sees
them. Branch exports bypass the export cache (cache entries describe main), so each one
runs a job; `export.Cached` is always `false`.

## Workflow examples

### Example 1: new datacenter provisioning

```go
br := createBranch("dc2-provisioning")           // as in Quick start
for _, step := range []struct{ model, path string }{
	{"dcim.site", "sites.jsonl.gz"},
	{"dcim.rack", "racks.jsonl.gz"},
	{"dcim.device", "devices.jsonl.gz"},
	{"dcim.interface", "interfaces.jsonl.gz"},
	{"dcim.cable", "cables.jsonl.gz"},
} {
	if _, err := client.Load(ctx, turbobulk.LoadRequest{Model: step.model, DataPath: step.path, Branch: br.Name}); err != nil {
		return err // the branch holds whatever succeeded; fix and rerun, or delete the branch
	}
}
// review in the UI, then merge
```

### Example 2: CMDB sync with review

1. Create `cmdb-sync-2026-01`.
2. Export current devices from **main** (`Export` without `Branch`), diff against the CMDB.
3. Upsert changes into the branch (`Mode: turbobulk.ModeUpsert`, `Branch: ...`).
4. Delete removed devices in the branch.
5. Export from the branch and confirm the delta matches what you computed.
6. Merge if correct; delete the branch if not.

### Example 3: rollback by deleting the branch

```go
err := client.RESTDelete(ctx, fmt.Sprintf("/api/plugins/branching/branches/%d/", br.ID), nil)
```

Everything staged in the branch is discarded; main is unchanged.

## Error handling

### Branch validation errors

Returned synchronously as `*APIError` with status `400`:

| Message | Cause | Resolution |
|---|---|---|
| `Branch 'xyz' not found` | No such branch | Create it first; check spelling |
| `Branch 'xyz' is not in READY state (status: provisioning)` | Still provisioning, or merging/syncing | Poll until `ready` |
| `netbox-branching plugin not installed` | Feature not enabled | Contact support |

```go
var apiErr *turbobulk.APIError
if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusBadRequest {
	fmt.Println(apiErr.Message) // "branch: Branch 'xyz' not found"
}
```

### Operation errors

Inside a branch, jobs fail for the same reasons as in main (foreign keys, unique
constraints, permissions) and surface as `*JobFailedError`. Only the branch is affected.

## Performance considerations

- Operating in a branch adds little overhead to the bulk operation itself.
- Branch **provisioning** time scales with the size of the branchable tables.
- **Merge** time scales with the number of changes; split very large changes across branches
  and review early.

## Limitations

1. **The branch must exist and be `ready`** before a TurboBulk call. TurboBulk never creates
   branches; use the branching REST API (as above) or the UI.
2. **One branch per request.** Submit separate requests for separate branches.
3. **Foreign keys resolve within the schema.** Load parents into the branch before children,
   and use branch-side ids.
4. **Do not sync main into a branch while a bulk job runs in it.** The result is undefined.
5. **Branch exports are not cached.**

## Troubleshooting

### Branch not found / not ready

```
400 Bad Request for POST .../load/: branch: Branch 'my-branch' is not in READY state (status: provisioning)
```

Poll the branch until its status is `ready`:

```go
var br branch
err := client.RESTGet(ctx, "/api/plugins/branching/branches/", url.Values{"name": {"my-branch"}}, &page)
```

### Branching not available

```
400 Bad Request ...: branch: netbox-branching plugin not installed
```

Ask NetBox Labs support to enable branching on the instance. The e2e suite's
`TestBranchScopedOperations` detects this (a `404` on the branches endpoint) and skips.

### Merge conflicts

If a merge fails on conflicts, review them in the branch UI, choose the branch or main
version per object, and retry. TurboBulk-generated changes conflict when the same object
was edited in main after the branch was created, or when a unique constraint would be
violated after merge.
