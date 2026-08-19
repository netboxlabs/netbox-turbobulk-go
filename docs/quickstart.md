# TurboBulk Quick Start Guide

Get started with TurboBulk in 5 minutes.

## Prerequisites

- [ ] **NetBox Cloud or NetBox Enterprise** instance with TurboBulk enabled
- [ ] **API token** with appropriate permissions (add/change/delete on target models)
- [ ] **Go 1.24+** for the client library (1.24.9+ if you also build the examples)

## Step 1: Get Your API Token

1. Log in to your NetBox instance
2. Navigate to **Admin > API Tokens** (or click your username → API Tokens)
3. Create a new token with appropriate permissions for the models you'll be working with
4. Copy the token value (v2 tokens start with `nbt_`)

## Step 2: Set Up Your Environment

```bash
# Set environment variables
export NETBOX_URL="https://your-instance-name.cloud.netboxapp.com"
export NETBOX_TOKEN="nbt_your-api-token"

# Add the TurboBulk client to your module
go get github.com/netboxlabs/netbox-turbobulk-go
```

## Step 3: Verify API Access

Test that TurboBulk is accessible:

```bash
curl -H "Authorization: Bearer $NETBOX_TOKEN" \
  "$NETBOX_URL/api/plugins/turbobulk/models/" | head -20
```

You should see a list of available models with their schemas.

## Step 4: Run Your First Example

### Using the Go Client

```go
package main

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/netboxlabs/netbox-turbobulk-go"
)

func main() {
	// Initialize client (uses NETBOX_URL and NETBOX_TOKEN env vars).
	c, err := turbobulk.New()
	if err != nil {
		log.Fatal(err)
	}

	// Create test data - 10 sites.
	sites := make([]map[string]any, 0, 10)
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("tb-site-%d", i)
		sites = append(sites, map[string]any{
			"name":   name,
			"slug":   name,
			"status": "active",
		})
	}

	// Write gzipped JSONL file.
	f, err := os.Create("sites.jsonl.gz")
	if err != nil {
		log.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	enc := json.NewEncoder(gz)
	for _, site := range sites {
		if err := enc.Encode(site); err != nil {
			log.Fatal(err)
		}
	}
	if err := gz.Close(); err != nil {
		log.Fatal(err)
	}
	if err := f.Close(); err != nil {
		log.Fatal(err)
	}

	// Submit bulk load.
	ctx := context.Background()
	result, err := c.Load(ctx, "dcim.site", "sites.jsonl.gz")
	if err != nil {
		log.Fatal(err)
	}
	if result.Data != nil {
		fmt.Printf("Rows inserted: %d\n", result.Data.RowsInserted)
	}
}
```

Save this as `hello_turbobulk.go` and run:

```bash
go run hello_turbobulk.go
```

Expected output:
```
Rows inserted: 10
```

## Common FK Column Naming Issue

> **IMPORTANT**: Foreign key columns must use the `_id` suffix.
>
> ```go
> // CORRECT:
> data := map[string]any{"site_id": 1, "device_type_id": 1}
>
> // WRONG (causes "FK value=0" errors):
> wrong := map[string]any{"site": 1, "device_type": 1}
> ```

## Next Steps

1. **Explore the examples** - See the [examples directory](../examples/) for progressive tutorials:
   - Basic site insert
   - Devices with FK resolution
   - ETL workflow (export → transform → load)
   - Bulk interface creation
   - Cable connections

2. **Read the documentation**:
   - [User Guide](user-guide.md) - When to use, what gets bypassed
   - [API Reference](api-reference.md) - Complete endpoint documentation
   - [Go Client](client.md) - Full client library reference

3. **Understand the tradeoffs**:
   - TurboBulk dispatches webhooks and event rules asynchronously
   - Use for bulk operations (>1,000 objects)
   - Use REST API for interactive changes

4. **Leverage export caching**:
   - Repeated exports return cached files if data hasn't changed
   - Use `turbobulk.WithForceRefresh()` to bypass cache
   - Use `turbobulk.WithCheckCacheOnly()` to verify cache status without creating jobs

## Troubleshooting

| Problem | Solution |
|---------|----------|
| `Connection refused` | Check NETBOX_URL is correct |
| `401 Unauthorized` | Check NETBOX_TOKEN is valid |
| `404 Not Found` on /turbobulk/ | TurboBulk may not be enabled - contact support |
| `FK value=0` errors | Use `_id` suffix for FK columns (e.g., `site_id`) |
| Jobs stuck in `pending` | Contact support |
| `Permission denied` | Request add/change/delete permissions from your administrator |
| `Write operations are disabled` | The server has `enable_writes: False` set — contact your administrator |

## Getting Help

- [Troubleshooting Guide](troubleshooting.md) - Detailed error resolution
- [Examples](../examples/) - Working code examples
- **NetBox Labs Support** - Contact support for platform issues
