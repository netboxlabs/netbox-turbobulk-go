# TurboBulk API Examples

High-performance bulk data operations for NetBox.

These examples demonstrate how to use the TurboBulk API for bulk insert, upsert, delete, and export operations. They progress from simple to complex, culminating in a full GPU datacenter cabling workflow.

## Prerequisites

- **NetBox 4.4.7+** with TurboBulk plugin installed
- **Go 1.26.5**
- **API token** with appropriate permissions

## Quick Start

```bash
cd examples

# Configure connection (option 1: environment variables)
export NETBOX_URL="http://your-netbox:8080"
export NETBOX_TOKEN="your-api-token"

# Or pass as arguments (option 2)
go run ./01-hello-turbobulk --url http://your-netbox:8080 --token your-token

# Run first example
go run ./01-hello-turbobulk
```

There is no `requirements.txt` to install: this module's `go.mod` declares its own dependencies, and `go run` fetches and builds them automatically.

## Verify Installation

Before running examples, verify TurboBulk is properly installed:

```bash
go run ./verify
```

This checks API connectivity, schema introspection, and dry-run validation.
Use `--test-data` to also test actual insert/delete operations.

> **Note:** TurboBulk runs pre-validation for IP addresses and prefixes in `auto` mode (the default).
> Use `WithDryRun()` combined with `WithValidationMode("full")` to catch all potential issues before committing.

## Example Progression

| Example | Description | Objects | Key Concepts |
|---------|-------------|---------|---------------|
| `01-hello-turbobulk` | Basic site insert | 10 sites | API connection, job polling |
| `02-device-inventory` | Device bulk insert | 1,000 devices | FK resolution, tags, custom fields |
| `03-export-transform` | ETL workflow | Existing sites matching `--filter-prefix` (required); rewrites them | Export→transform→upsert |
| `04-interface-bulk` | Interface creation | 800 interfaces | Dependency order |
| `05-cable-connections` | Cable creation | 50 cables | CableTermination, ContentType |
| `06-gpu-datacenter-cabling` | Full datacenter | ~35K-200K cables | Iterative design workflow |
| `07-post-hooks` | Post-operation hooks | Demo | Hook configuration, best practices |
| `08-branching-workflow` | NetBox Branching integration | Demo | Branch-aware bulk operations, isolation |
| `09-cached-exports` | Export caching | Demo | Cache hit/miss, force refresh, client caching |
| `10-validation-best-practices` | Validation patterns | Demo | dry_run, validation_mode, error handling |
| `11-event-streams` | Event dispatch | Demo | Event configuration, dispatch_events parameter |
| `12-format-comparison` | Format comparison | Demo | JSONL vs Parquet side-by-side comparison |

`08-branching-workflow` is present here even though the upstream Python README's table skipped straight from `07` to `09` — `08_branching_workflow.py` existed in the Python examples all along; its omission from that table was a documentation gap, fixed in this port.

## Example Descriptions

### 01 - Hello TurboBulk
The simplest possible example. Creates 10 sites to verify your connection works.

```bash
go run ./01-hello-turbobulk --prefix test --count 10

# Remove the sites this created
go run ./01-hello-turbobulk --prefix test --cleanup
```

### 02 - Device Inventory
Bulk insert devices with proper FK resolution. Demonstrates:
- Fetching reference data (sites, device types, roles)
- Building name→PK lookup maps
- Generating devices with random attributes
- Using tags and custom fields

```bash
go run ./02-device-inventory --prefix inv --count 1000

# Remove the devices this created
go run ./02-device-inventory --prefix inv --cleanup
```

> **Note:** `--cleanup` on 01 and 02 has no equivalent in the original Python examples, which had no way to remove what they created; repeated runs against a live NetBox would accumulate sites and devices. It was added in this port so both examples are safe to run more than once.

### 03 - Export Transform Reimport
Classic ETL workflow:
1. Export existing sites to JSONL
2. Transform data (add custom fields, update descriptions)
3. Upsert back to NetBox

```bash
go run ./03-export-transform --filter-prefix test
```

> **Warning:** this example rewrites every site whose name starts with `--filter-prefix`. It appends ` [ETL processed]` to the description and sets the `etl_processed` and `etl_source` custom field values. `--filter-prefix` is required, so the example cannot rewrite the whole instance by accident. Use a prefix that matches only test sites. A rerun does not append the suffix a second time.

### 04 - Interface Bulk Operations
Create interfaces for existing devices. Shows dependency loading order (devices must exist before interfaces).

```bash
go run ./04-interface-bulk --device-prefix inv --interfaces-per-device 8
```

### 05 - Cable Connections
Create cables between interfaces. Demonstrates the two-phase cable loading:
1. Load Cable records, export to get IDs
2. Load CableTermination records with cable FKs

```bash
go run ./05-cable-connections --device-prefix inv --max-cables 50
```

### 06 - GPU Datacenter Cabling
Full iterative cabling design workflow for AI/ML datacenters:

```bash
# Set up infrastructure (site, device types, roles)
go run ./06-gpu-datacenter-cabling setup

# Create devices and interfaces
go run ./06-gpu-datacenter-cabling devices

# Push initial cabling design
go run ./06-gpu-datacenter-cabling push

# Check status
go run ./06-gpu-datacenter-cabling status

# Delete cables for redesign
go run ./06-gpu-datacenter-cabling delete

# Push modified design
go run ./06-gpu-datacenter-cabling push

# Cleanup when done
go run ./06-gpu-datacenter-cabling teardown
```

Topology scaling options:
```bash
# Small topology (~4K cables)
go run ./06-gpu-datacenter-cabling push --pods 2

# Default topology (~35K cables)
go run ./06-gpu-datacenter-cabling push --pods 8

# Large topology (~175K cables)
go run ./06-gpu-datacenter-cabling push --pods 40
```

## Common Patterns

### 1. FK Resolution
TurboBulk requires integer PKs for foreign keys. **Important:** Use the database column name with `_id` suffix (e.g., `site_id`, `device_type_id`, `role_id`), not the Django field name (e.g., `site`, `device_type`, `role`).

```go
// 1. Fetch reference data
sites, err := c.RESTGetAll(ctx, "/api/dcim/sites/", nil)

// 2. Build lookup map. JSON numbers decode as float64, so IDs are read
// through runner.IntField rather than a direct type assertion.
siteNameToID := map[string]int{}
for _, s := range sites {
	if id, ok := runner.IntField(s, "id"); ok {
		siteNameToID[s["name"].(string)] = id
	}
}

// 3. Use in your data (FK columns use DB column name with _id suffix)
deviceRows := []map[string]any{{
	"name":            "device-1",
	"site_id":         siteNameToID["NYC-DC1"], // FK uses _id suffix
	"device_type_id":  deviceTypeID,            // FK uses _id suffix
}}
```

Common FK column names:
- `site_id`, `device_id`, `device_type_id`, `role_id`, `rack_id`
- `manufacturer_id`, `platform_id`, `tenant_id`, `location_id`
- `cable_id`, `termination_type_id` (for CableTermination)

### 2. Dependency Order
Load objects in FK dependency order:
1. Sites, Manufacturers, Tags
2. Device Types, Device Roles
3. Racks (depends on Site)
4. Devices (depends on Site, DeviceType, Role, Rack)
5. Interfaces (depends on Device)
6. Cables, CableTerminations (depends on Interfaces)

### 3. Job Status Polling
`c.Load` and `c.Delete` poll to completion by default. To submit without waiting and poll manually, use `WithNoWait` and `c.JobStatus`:

```go
result, err := c.Load(ctx, "dcim.device", path, turbobulk.WithNoWait())
jobID := result.JobID

// Check status
status, err := c.JobStatus(ctx, jobID)
fmt.Println(status.Status) // "pending", "completed", "errored"
```

### 4. Upsert (Insert or Update)
Use upsert mode to update existing records:

```go
result, err := c.Load(ctx, "dcim.device", path,
	turbobulk.WithMode("upsert"),
	turbobulk.WithConflictFields("name", "site"), // Match on these fields
)
```

### 5. Bulk Delete
Delete by exporting IDs first:

```go
// Export IDs to delete
exportResult, err := c.Export(ctx, "dcim.device",
	turbobulk.WithFilters(map[string]any{"name__startswith": "old-"}),
	turbobulk.WithFields("id"),
)

// Read the exported IDs and write a delete file
rows, err := jsonlutil.Read(exportResult.Path)
ids := idsFrom(rows) // extract "id" from each row
err = jsonlutil.CreatePK(ids, deletePath, true)

// Delete
result, err := c.Delete(ctx, "dcim.device", deletePath)
```

### 07 - Post-Operation Hooks
Demonstrates configuring post-operation hooks for data consistency:

```bash
go run ./07-post-hooks

# Cleanup test data
go run ./07-post-hooks --cleanup
```

Shows:
- Using hooks with load operations
- Disabling hooks for performance
- Selective hook usage per operation type
- Best practices for large imports

### 08 - NetBox Branching Workflow
Demonstrates the complete workflow for using TurboBulk with the netbox-branching plugin for branch-aware bulk operations:

```bash
go run ./08-branching-workflow

# Merge the test branch to main
go run ./08-branching-workflow --merge

# Cleanup test branch and data
go run ./08-branching-workflow --cleanup
```

Shows:
- Checking whether the netbox-branching plugin is available
- Creating a branch and loading data into it, isolated from main
- Verifying data isolation between a branch and main
- Upserting and deleting within a branch
- Inspecting a branch's diff and (optionally) merging it

Requires the netbox-branching plugin to be installed and configured; the example detects its absence and exits with a clear error rather than a partial run.

### 09 - Cached Exports
Demonstrates TurboBulk's export caching feature for efficient repeated exports:

```bash
go run ./09-cached-exports
```

Shows:
- Cache HIT vs MISS behavior
- `WithForceRefresh()` to bypass the cache
- `WithCheckCacheOnly()` to verify cache status without creating a job
- `WithClientCacheKey` for 304 Not Modified responses
- Client-side caching workflow for sync jobs

### 10 - Validation Best Practices
Demonstrates TurboBulk's validation system for safe bulk operations:

```bash
go run ./10-validation-best-practices
```

Shows:
- Using `WithDryRun()` for pre-flight validation
- `WithValidationMode` (`auto`, `full`, `none`)
- Handling pre-validation errors
- Best practices for IP addresses, prefixes, and cables

## Utilities

### turbobulk.Client

The client lives in the parent module, `github.com/netboxlabs/netbox-turbobulk-go`, and these examples import it the normal Go way:

```go
import "github.com/netboxlabs/netbox-turbobulk-go"

c, err := turbobulk.New() // reads NETBOX_URL and NETBOX_TOKEN from the environment
```

Features:
- Connection from options (`WithBaseURL`, `WithToken`) or environment
- Automatic job polling with progress (`WithProgress(turbobulk.LogProgress(os.Stdout))`)
- `Load()`, `Delete()`, `Export()`, `Validate()` methods
- `Template()` for schema discovery
- REST API helpers (`RESTGet()`, `RESTGetAll()`)
- `ContentTypeID()` for GenericFK fields

### Data File Utilities (`internal/jsonlutil`, `internal/parquetutil`)

**JSONL (`internal/jsonlutil`, recommended):**
- `Create(rows, path, gzip)` - create from a slice of row maps
- `Read(path)` - read into a slice of row maps
- `CreatePK(ids, path, gzip)` - create an ID-only file for deletes
- `RowCount(path)` - count rows without decoding them all

**Parquet (`internal/parquetutil`, high performance):**
- `Create(cols, path)` - create from a column-oriented map
- `Read(path)` - read into a column-oriented map
- `CreatePK(ids, path)` - create an ID-only file for deletes
- `SchemaSite()`, `SchemaDevice()`, `SchemaInterface()`, `SchemaCable()`, `SchemaCableTermination()` - column-name helpers for common NetBox models

Both packages are internal to this module (`examples/internal/...`), not published — they exist to keep each numbered example short, not as a general-purpose library.

### GPU Topology Generator (`internal/topology`)
- `Config` (via `topology.Default()`) for spine-leaf configs
- Device, interface, and cable generation
- Scales from ~5K to ~200K+ cables

## Troubleshooting

| Error | Cause | Solution |
|-------|-------|----------|
| "No sites found" | Missing prerequisite data | Create sites first |
| "FK constraint violation" | Referenced object doesn't exist | Load in dependency order |
| "FK value=0" | Wrong column name for FK | Use `_id` suffix (e.g., `site_id` not `site`) |
| "Unique constraint violation" | Duplicate key | Use upsert mode or change prefix |
| "Permission denied" | Missing permissions | Grant add/change/delete on model |
| "Write operations are disabled" | Server has `enable_writes: False` | Contact administrator |
| "Connection refused" | NetBox not running | Check NETBOX_URL |

### 11 - Event Streams Integration
Demonstrates TurboBulk's event streams integration for webhooks and event rules:

```bash
go run ./11-event-streams --prefix evt

# Cleanup test data
go run ./11-event-streams --prefix evt --cleanup
```

Shows:
- Event dispatch enabled by default
- Using `WithDispatchEvents(false)` for initial data loads
- Configuration options (`dispatch_events`, `events_chunk_size`)
- Recommended workflow for large imports

### 12 - Format Comparison
Compares JSONL and Parquet formats side-by-side:

```bash
go run ./12-format-comparison --count 1000 --prefix fmt

# Cleanup test data
go run ./12-format-comparison --prefix fmt --cleanup
```

Shows:
- Creating data in both formats
- File size comparison
- Load performance comparison
- When to use each format

This example uses a 100ms poll interval (`turbobulk.WithPollInterval`) instead of the client's 1-second default. At the default `--count` of 1,000 rows, both the JSONL and Parquet loads finish within a single 1-second tick, so a 1-second poll would just measure how long the poller took to notice completion — quantized to whole seconds — rather than any real difference between the two formats, which is the entire point of the comparison. The original Python example's hand-rolled polling loop had the same flaw; the short interval here is a deliberate improvement over it, not a port of it.

## Test Harnesses

### `verify`
Checks that a TurboBulk installation is reachable and working: API connectivity, schema introspection, template generation, and dry-run validation, plus (with `--test-data`) a real insert and delete. Exits non-zero if any check fails, so it doubles as a CI smoke test.

```bash
go run ./verify
go run ./verify --test-data
```

### `run-all`
Runs the twelve numbered examples in sequence with a shared prefix, reporting a pass/fail summary and exiting non-zero if any example failed.

```bash
go run ./run-all
go run ./run-all --skip 08-branching-workflow   # exclude examples needing the netbox-branching plugin
go run ./run-all --only 01,02,03                # run only these
```

`06-gpu-datacenter-cabling` always runs with a scaled-down topology (1 pod, a few dozen cables) regardless of flags, since its own defaults create tens of thousands of objects — far too many for a routine smoke test. `08-branching-workflow` requires the netbox-branching plugin; it runs by default and reports FAIL if the plugin isn't installed, with `--skip` available to exclude it from a run where that's expected.

## Performance Tips

1. **Batch size**: TurboBulk processes in 10K row chunks by default
2. **File format**: JSONL for easy integration, Parquet for maximum throughput
3. **Compression**: JSONL is auto-compressed with gzip
4. **Indexes**: Large imports may be faster with indexes disabled
5. **Post-hooks**: Disable if not needed (search reindex, denormalization)
6. **Event dispatch**: Disable with `WithDispatchEvents(false)` for initial loads (10k+ objects)

Expected throughput:
- Insert: 8,000-15,000 rows/sec
- Upsert: 6,000-12,000 rows/sec
- Delete: 4,000-8,000 rows/sec
- Export: 15,000-25,000 rows/sec
