# TurboBulk Client

Go client library for the TurboBulk NetBox plugin — high-performance bulk data operations for NetBox.

**Requires:** NetBox Cloud or NetBox Enterprise with TurboBulk enabled.

## Features

- **Massive Performance Gains**: Tens of thousands of objects/sec vs hundreds with REST API
- **Bulk Operations**: Insert, upsert, delete, and export millions of rows
- **Multiple Formats**: JSONL (default, easy) or Parquet (fastest)
- **Validation Modes**: Choose between speed (`none`), balanced (`auto`), or thoroughness (`full`)
- **Export Caching**: Repeated exports return cached files if data unchanged
- **Changelog Support**: Optional ObjectChange audit trail for bulk operations
- **Async Event Dispatch**: Webhooks and event rules triggered asynchronously after operations
- **Full NetBox Support**: All core models—sites, devices, interfaces, cables, IPs, and more
- **Branching Support**: Works with NetBox Branching for change management

## Installation

```bash
go get github.com/netboxlabs/netbox-turbobulk-go
```

The library has no dependencies beyond the Go standard library. The examples are a
separate module and pull in a Parquet library; see [examples/](examples/).

## Authentication

TurboBulk uses your NetBox API token for authentication. The client auto-detects
the token version from the format:

| Token Version | Format | Auth Header |
|---------------|--------|-------------|
| **v2** (default in NetBox 4.5+) | `nbt_<key>.<plaintext>` | `Bearer nbt_<key>.<plaintext>` |
| **v1** (legacy) | 40-character string | `Token <value>` |

**Getting a v2 token:** When you create a token in NetBox 4.5+, the default version
is v2. The full token value (starting with `nbt_`) is shown **only once** at creation
time. Copy the complete value including the `nbt_` prefix — you'll need the entire
string (e.g., `nbt_abc123defghi.longrandomstring...`).

If you're using the NetBox API to create tokens, combine the `key` and `token`
fields from the response: `nbt_<key>.<token>`.

## Quick Start

### Environment Setup

```bash
export NETBOX_URL="https://your-instance-name.cloud.netboxapp.com"
export NETBOX_TOKEN="nbt_your-api-token"  # Full v2 token including nbt_ prefix
```

### Bulk Insert Sites

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/netboxlabs/netbox-turbobulk-go"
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
	// Data is populated on success, but check anyway: which fields (and
	// whether Data itself is set) depends on the operation.
	if res.Data != nil {
		fmt.Printf("Inserted %d sites\n", res.Data.RowsInserted)
	}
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
switch {
case res.Data == nil:
	fmt.Println("No validation data returned")
case res.Data.Valid:
	fmt.Println("Validation passed")
	if _, err := c.Load(ctx, "dcim.site", "sites.jsonl.gz"); err != nil {
		log.Fatal(err)
	}
default:
	fmt.Println("Errors:", res.Data.Errors)
}
```

## API Overview

| Method | Description |
|--------|-------------|
| `c.Load(ctx, model, path, opts...)` | Bulk insert or upsert |
| `c.Delete(ctx, model, path, opts...)` | Bulk delete by key |
| `c.Export(ctx, model, opts...)` | Export to JSONL/Parquet |
| `c.Validate(ctx, model, path, opts...)` | Validate without committing |
| `c.Template(ctx, model, opts...)` | Get required fields |
| `c.Models(ctx)` | List available models |
| `c.WaitForJob(ctx, jobID, opts...)` | Poll a job to completion |

## Data Formats

### JSONL (Default)

One JSON object per line. Easy to create in any language:

```go
package main

import (
	"compress/gzip"
	"encoding/json"
	"log"
	"os"
)

func main() {
	rows := []map[string]any{
		{"name": "site-1", "slug": "site-1", "status": "active"},
	}

	f, err := os.Create("sites.jsonl.gz")
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()

	gz := gzip.NewWriter(f)
	defer gz.Close()

	enc := json.NewEncoder(gz)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			log.Fatal(err)
		}
	}
}
```

### Parquet (Fastest)

For maximum throughput with large datasets (100K+ rows), use a Parquet library such
as [`parquet-go`](https://github.com/parquet-go/parquet-go):

```go
package main

import (
	"log"
	"os"

	"github.com/parquet-go/parquet-go"
)

type site struct {
	Name   string `parquet:"name"`
	Slug   string `parquet:"slug"`
	Status string `parquet:"status"`
}

func main() {
	f, err := os.Create("sites.parquet")
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()

	rows := []site{
		{Name: "site-1", Slug: "site-1", Status: "active"},
		{Name: "site-2", Slug: "site-2", Status: "active"},
	}
	if err := parquet.Write(f, rows); err != nil {
		log.Fatal(err)
	}
}
```

The library itself has no Parquet dependency; the examples module wraps this pattern
in `internal/parquetutil` so each numbered example stays short. See
[examples/](examples/).

## Validation Modes

Control the trade-off between speed and validation thoroughness:

| Mode | Speed | Coverage | Use When |
|------|-------|----------|----------|
| `none` | Fastest | Database constraints only | Trusted data, migrations |
| `auto` | Fast | DB + IP/prefix validation | Normal bulk operations (default) |
| `full` | Slower | Complete Django validation | Complex models, critical data |

```go
// Use full validation for complex models like cables
res, err := c.Load(ctx, "dcim.cable", "cables.jsonl.gz", turbobulk.WithValidationMode(turbobulk.ValidationModeFull))

// Skip validation for trusted migration data
res, err := c.Load(ctx, "dcim.site", "sites.jsonl.gz", turbobulk.WithValidationMode(turbobulk.ValidationModeNone))
```

## Foreign Key Columns

**Important**: FK columns must use the `_id` suffix:

```go
// Correct
map[string]any{"site_id": 1, "device_type_id": 5}

// Wrong (causes errors)
map[string]any{"site": 1, "device_type": 5}
```

## Error Handling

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

## Environment Variables

| Variable | Description |
|----------|--------------|
| `NETBOX_URL` | NetBox base URL (e.g., `https://demo.cloud.netboxapp.com`) |
| `NETBOX_TOKEN` | API authentication token (v2 format: `nbt_...`) |

## Documentation

- **[Quick Start Guide](docs/quickstart.md)** - Get running in 5 minutes
- **[User Guide](docs/user-guide.md)** - When to use TurboBulk, operational details
- **[API Reference](docs/api-reference.md)** - Complete endpoint documentation
- **[Go Client Library](docs/client.md)** - Full Go client reference
- **[Branching Guide](docs/branching.md)** - NetBox Branching integration
- **[Examples](examples/)** - Progressive tutorials from hello-world to 200K cables
- **[Troubleshooting](docs/troubleshooting.md)** - Common errors and solutions
- **[Changelog](CHANGELOG.md)** - Version history

## Examples

The [examples directory](examples/) contains progressive tutorials:

| Example | Description |
|---------|-------------|
| `01-hello-turbobulk` | Basic site insert |
| `02-device-inventory` | Devices with FK resolution |
| `03-export-transform` | ETL workflow |
| `04-interface-bulk` | Bulk interface creation |
| `05-cable-connections` | Cable terminations |
| `06-gpu-datacenter-cabling` | Large-scale cabling (~35K-200K cables) |
| `07-post-hooks` | Post-operation hooks |
| `08-branching-workflow` | NetBox Branching integration |
| `09-cached-exports` | Export caching strategies |
| `10-validation-best-practices` | Validation patterns |
| `11-event-streams` | Event dispatch (`dispatch_events`) for webhooks and event rules |
| `12-format-comparison` | JSONL vs Parquet performance |

## When to Use TurboBulk

| Use Case | TurboBulk | REST API |
|----------|-----------|----------|
| Initial data population (>1,000 objects) | Yes | No |
| Regular syncs from external systems | Yes | No |
| Data migration between instances | Yes | No |
| Bulk exports for analytics | Yes | No |
| Interactive single-object changes | No | Yes |
| Operations needing custom validation | No | Yes |

## Requirements

- NetBox Cloud or NetBox Enterprise with TurboBulk enabled
- Go 1.24+ (the examples module needs 1.24.9+)
- API token with appropriate permissions
- Write APIs (load, delete) require `enable_writes: True` in server plugin config (disabled by default)

## License

Apache License 2.0 - see [LICENSE](LICENSE) for details.

## Support

For issues with the TurboBulk plugin or client library, contact NetBox Labs support.
