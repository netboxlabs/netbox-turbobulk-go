# Quick Start

Get a first bulk load running in five minutes.

## Prerequisites

- [ ] **NetBox Cloud or NetBox Enterprise** with TurboBulk enabled and `enable_writes: True`
- [ ] **API token** with `add` (and for upserts `change`) permission on the models you will load
- [ ] **Go 1.22+** for the client; Go 1.24+ if you also want the optional `parquet` module

## Step 1: Get your API token

1. Log in to NetBox.
2. Open **API Tokens** (your username menu, or Admin → API Tokens).
3. Create a token with the permissions you need. Tick *write enabled*.
4. Copy the value. v2 tokens start with `nbt_`; the client sends them as `Bearer` and legacy 40-character tokens as `Token` automatically.

## Step 2: Set up your environment

```bash
export NETBOX_URL="https://your-instance.cloud.netboxapp.com"
export NETBOX_TOKEN="nbt_..."

mkdir hello-turbobulk && cd hello-turbobulk
go mod init example.com/hello-turbobulk
go get github.com/netboxlabs/netbox-turbobulk-go
```

## Step 3: Verify API access

```bash
curl -H "Authorization: Bearer $NETBOX_TOKEN" \
  "$NETBOX_URL/api/plugins/turbobulk/models/" | head -c 400
```

You should see a JSON list of models. A `404` means TurboBulk is not enabled on the instance.

## Step 4: Your first load

Save as `main.go`:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
)

// Column names follow the model's TurboBulk schema. Foreign keys end in _id.
type site struct {
	Name   string `json:"name"`
	Slug   string `json:"slug"`
	Status string `json:"status"`
}

func main() {
	// Reads NETBOX_URL and NETBOX_TOKEN from the environment.
	client, err := turbobulk.New(turbobulk.WithUserAgent("hello-turbobulk"))
	if err != nil {
		log.Fatal(err)
	}

	rows := make([]site, 0, 10)
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("tb-site-%d", i)
		rows = append(rows, site{Name: name, Slug: name, Status: "active"})
	}
	// .gz suffix → gzipped JSONL, which is what the server likes best.
	if err := turbobulk.WriteJSONL("sites.jsonl.gz", rows); err != nil {
		log.Fatal(err)
	}

	job, err := client.Load(context.Background(), turbobulk.LoadRequest{
		Model:    "dcim.site",
		DataPath: "sites.jsonl.gz",
		Progress: turbobulk.LogProgress(os.Stdout), // optional: print job progress
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Rows inserted: %d\n", job.Data.RowsInserted)
}
```

```bash
go run .
```

Expected output (progress lines vary):

```
Submitted load job 4f8c... for dcim.site
[0.2s] job: running
[1.1s] job: completed
Completed: 10 rows inserted in 0.6s
Rows inserted: 10
```

Running it a second time fails with a `*JobFailedError` whose `ErrorType()` is `unique`
and whose message suggests upsert mode. To make the program idempotent, upsert on the slug:

```go
job, err := client.Load(ctx, turbobulk.LoadRequest{
	Model:          "dcim.site",
	DataPath:       "sites.jsonl.gz",
	Mode:           turbobulk.ModeUpsert,
	ConflictFields: []string{"slug"},
})
```

## The one thing everyone gets wrong: foreign key columns

Foreign keys are integer primary keys in a column named `<field>_id`:

```go
// CORRECT
row := map[string]any{"name": "sw-1", "site_id": 1, "device_type_id": 7, "role_id": 3, "status": "active"}

// WRONG — causes "FK value=0" / NOT NULL errors
row := map[string]any{"name": "sw-1", "site": 1, "device_type": "QFX5120"}
```

Ask the server what a model needs instead of guessing:

```go
tmpl, _ := client.Template(ctx, "dcim.device", false)
fmt.Println(tmpl.Names()) // [name device_type_id role_id site_id status ...]
```

## Validate before you commit

A dry run costs one job and writes nothing:

```go
result, err := client.Validate(ctx, turbobulk.LoadRequest{Model: "dcim.device", DataPath: "devices.jsonl.gz"})
if err != nil {
	log.Fatal(err) // transport / auth / job failure
}
if err := result.Err(); err != nil {
	log.Fatal(err) // *ValidationError: one line per offending row
}
```

## Next steps

1. **Explore the [examples](../examples/)**: device inventories with FK resolution, export → transform → upsert, validation patterns, cached exports, post-hooks, branching, Parquet.
2. **Read the docs**: the [Client Library](client.md) reference, the [User Guide](user-guide.md) on what TurboBulk bypasses, and the [TurboBulk documentation](https://netboxlabs.com/docs/netbox-cloud/turbobulk/) for the server side.
3. **Understand the trade-offs**: webhooks and event rules fire asynchronously after the job; use TurboBulk for bulk (thousands of rows) and the REST API for interactive changes.
4. **Use the export cache**: repeated exports of unchanged data are served from cache; send `ClientCacheKey` and `ClientCacheVersion` to get a `304` instead of a download, or `CheckExportCache` to ask whether anything changed.

## Troubleshooting

| Problem | Solution |
|---|---|
| `connection failed` / DNS errors | Check `NETBOX_URL` (scheme and host) |
| `*AuthenticationError` | Check `NETBOX_TOKEN`; the error's `Hint` explains v1 vs v2 tokens |
| `404` on `/api/plugins/turbobulk/` | TurboBulk is not enabled on the instance — contact support |
| `FK value=0` / NOT NULL on a foreign key | Use the `_id` suffix (`site_id`, not `site`) |
| `ErrPermissionDenied` | Ask your administrator for add/change/delete on the model |
| `ErrWritesDisabled` | The server has `enable_writes: False` — ask your administrator |
| Job stays `pending` | The RQ worker is not running — contact support |

More in the [Troubleshooting Guide](troubleshooting.md).
