// Command cached-exports shows the export cache from a client's point of view:
// a first export runs a job, repeats are served from cache, a client that
// remembers the cache key and version gets a 304 instead of a download, and
// CheckExportCache answers "has anything changed?" without transferring data.
//
//	go run ./cached-exports --model dcim.site
package main

import (
	"flag"
	"fmt"
	"os"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

func main() {
	flags := exampleutil.Define("")
	model := flag.String("model", "dcim.site", "model to export")
	flag.Parse()

	client, err := flags.Client("cached-exports")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	req := turbobulk.ExportRequest{Model: *model, Fields: []string{"id", "name"}}

	exampleutil.Section("1. First export (runs a job, populates the cache)")
	first, err := client.Export(ctx, req)
	if err != nil {
		exampleutil.Exit(err)
	}
	defer func() { _ = os.Remove(first.Path) }()
	describe(first)

	exampleutil.Section("2. Same export again")
	second, err := client.Export(ctx, req)
	if err != nil {
		exampleutil.Exit(err)
	}
	defer func() { _ = os.Remove(second.Path) }()
	describe(second)

	exampleutil.Section("3. Conditional export with the remembered key and version")
	// Persist CacheKey and CacheVersion next to your copy of the file. When
	// both still match, the server answers 304 and nothing is downloaded.
	cond := req
	cond.ClientCacheKey, cond.ClientCacheVersion = second.CacheKey, second.CacheVersion
	third, err := client.Export(ctx, cond)
	if err != nil {
		exampleutil.Exit(err)
	}
	describe(third)

	exampleutil.Section("4. Probe without downloading")
	probe, err := client.CheckExportCache(ctx, req)
	if err != nil {
		exampleutil.Exit(err)
	}
	describe(probe)

	exampleutil.Section("5. Force a fresh export")
	fresh := req
	fresh.ForceRefresh = true
	fresh.NoDownload = true // just prove a job ran; skip the transfer
	fourth, err := client.Export(ctx, fresh)
	if err != nil {
		exampleutil.Exit(err)
	}
	describe(fourth)
}

func describe(r *turbobulk.ExportResult) {
	switch {
	case r.NotModified:
		fmt.Printf("  304 not modified: your copy (version %s) is current\n", r.CacheVersion)
	case r.Cached && r.Path == "" && r.DownloadURL != "":
		fmt.Printf("  cache hit (no download requested): %d rows, version %s\n", r.RowCount, r.CacheVersion)
	case r.Cached:
		fmt.Printf("  cache hit: %d rows, version %s -> %s\n", r.RowCount, r.CacheVersion, r.Path)
	case r.Job != nil:
		fmt.Printf("  job %s ran: %d rows, cache_stored=%v version %s\n", r.JobID, r.RowCount, deref(r.CacheStored), r.CacheVersion)
	default:
		fmt.Printf("  cache miss: %s\n", r.Message)
	}
}

func deref(b *bool) bool { return b != nil && *b }
