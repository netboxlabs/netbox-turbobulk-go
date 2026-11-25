// Command event-streams shows how bulk loads feed NetBox's event pipeline
// (webhooks, event rules, event streams) and how to turn that off for large
// initial loads.
//
//	go run ./event-streams --prefix evt
//	go run ./event-streams --prefix evt --cleanup
//
// Events are dispatched asynchronously by a follow-up job whose id the load
// reports as event_dispatch_job_id. Setting DispatchEvents to false skips it;
// leaving it unset defers to the server's dispatch_events setting.
package main

import (
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

type site struct {
	Name   string `json:"name"`
	Slug   string `json:"slug"`
	Status string `json:"status"`
}

type idRow struct {
	ID int `json:"id"`
}

func main() {
	flags := exampleutil.Define("evt")
	cleanup := flag.Bool("cleanup", false, "delete the sites this example created and exit")
	flag.Parse()

	client, err := flags.Client("event-streams")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	if *cleanup {
		ids, err := turbobulk.RESTList[idRow](ctx, client, "/api/dcim/sites/", url.Values{"slug__isw": {flags.Prefix + "-"}, "brief": {"1"}})
		if err != nil {
			exampleutil.Exit(err)
		}
		if len(ids) == 0 {
			fmt.Println("nothing to clean up")
			return
		}
		job, err := client.Delete(ctx, turbobulk.DeleteRequest{Model: "dcim.site", DataPath: write(ids, "evt-delete.jsonl"), DispatchEvents: turbobulk.Bool(false)})
		if err != nil {
			exampleutil.Exit(err)
		}
		fmt.Printf("deleted %d sites (no events dispatched)\n", job.Data.RowsDeleted)
		return
	}

	exampleutil.Section("1. Default load: events dispatched")
	rows := make([]site, 0, 5)
	for i := 1; i <= 5; i++ {
		rows = append(rows, site{fmt.Sprintf("%s-site-%d", flags.Prefix, i), fmt.Sprintf("%s-site-%d", flags.Prefix, i), "active"})
	}
	job, err := client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: write(rows, "evt-sites.jsonl.gz")})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("loaded %d sites\n", job.Data.RowsInserted)
	switch {
	case job.Data.EventDispatchJobID != "":
		fmt.Printf("event dispatch job %s queued: webhooks and event rules will see these creates\n", job.Data.EventDispatchJobID)
	case len(job.Data.EventDispatchNote) > 0:
		fmt.Printf("events skipped: %s\n", job.Data.EventDispatchNote)
	default:
		fmt.Println("no event dispatch job (dispatch_events is off in the server configuration)")
	}

	exampleutil.Section("2. Initial load: events off for throughput")
	bulk := make([]site, 0, 100)
	for i := 1; i <= 100; i++ {
		bulk = append(bulk, site{fmt.Sprintf("%s-bulk-%03d", flags.Prefix, i), fmt.Sprintf("%s-bulk-%03d", flags.Prefix, i), "active"})
	}
	job, err = client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: write(bulk, "evt-bulk.jsonl.gz"), DispatchEvents: turbobulk.Bool(false)})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("loaded %d sites; event dispatch job: %q (none)\n", job.Data.RowsInserted, job.Data.EventDispatchJobID)

	exampleutil.Section("3. Where the switch lives")
	fmt.Println(`server-wide:   PLUGINS_CONFIG['netbox_turbobulk']['dispatch_events'] (default True)
               'events_chunk_size' controls objects per serialization batch
per request:   LoadRequest/DeleteRequest.DispatchEvents
               nil   -> server default
               true  -> always dispatch
               false -> never dispatch (initial migrations, replays)
branches:      events are deferred until the branch is merged (event_dispatch_skipped)`)
	fmt.Printf("\nclean up with: go run ./event-streams --prefix %s --cleanup\n", flags.Prefix)
}

func write[T any](rows []T, name string) string {
	path := filepath.Join(os.TempDir(), name)
	if err := turbobulk.WriteJSONL(path, rows); err != nil {
		exampleutil.Exit(err)
	}
	return path
}
