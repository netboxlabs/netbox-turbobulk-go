// Command hello is the smallest useful TurboBulk program: it bulk-inserts a
// handful of sites and prints what the server did.
//
//	export NETBOX_URL=https://netbox.example.com
//	export NETBOX_TOKEN=nbt_...
//	go run ./hello --count 10 --prefix hello
//
// It needs a token that may add sites and a server with enable_writes: True.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

// Column names follow the model's TurboBulk schema (see `ModelSchema`):
// plain fields keep their name, foreign keys end in _id.
type site struct {
	Name        string `json:"name"`
	Slug        string `json:"slug"`
	Status      string `json:"status"`
	Description string `json:"description"`
}

func main() {
	flags := exampleutil.Define("hello")
	count := flag.Int("count", 10, "number of sites to create")
	flag.Parse()

	client, err := flags.Client("hello")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	// 1. Write the rows as gzipped JSONL. WriteJSONL compresses when the path
	//    ends in .gz; the server detects the format from the file.
	rows := make([]site, 0, *count)
	for i := 1; i <= *count; i++ {
		name := fmt.Sprintf("%s-dc-%02d", flags.Prefix, i)
		rows = append(rows, site{Name: name, Slug: name, Status: "active", Description: "created by the hello example"})
	}
	path := filepath.Join(os.TempDir(), "hello_sites.jsonl.gz")
	if err := turbobulk.WriteJSONL(path, rows); err != nil {
		exampleutil.Exit(err)
	}

	// 2. Submit the load and wait. Progress events are printed as the job
	//    moves through pending -> running -> completed.
	job, err := client.Load(ctx, turbobulk.LoadRequest{
		Model:    "dcim.site",
		DataPath: path,
		Progress: turbobulk.LogProgress(os.Stdout),
	})
	if err != nil {
		exampleutil.Exit(err)
	}

	fmt.Printf("\nInserted %d sites in %s (job %s)\n", job.Data.RowsInserted, job.Duration().Round(1e6), job.JobID)
	fmt.Printf("Changelog entries: %d\n", job.Data.ChangelogsCreated)
	fmt.Printf("See them at %s/dcim/sites/?q=%s\n", client.BaseURL(), flags.Prefix)
}
