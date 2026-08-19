// Example 11: Event Streams Integration
//
// Demonstrates TurboBulk's event streams support, showing how bulk operations
// trigger the same event pipeline as normal REST API operations.
//
// Key concepts:
//   - Event dispatch enabled by default
//   - Per-request dispatch_events parameter
//   - Use dispatch_events=False for large initial loads
//   - Events dispatched asynchronously after operation completes
//
// Prerequisites:
//   - NetBox Cloud or Enterprise with TurboBulk enabled
//   - Authentication token
//
// Usage:
//
//	go run ./11-event-streams --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
//
// The Python original called two client methods that do not exist:
// client.wait_for_job (the Python client only ever had a private
// _wait_for_job) and client.delete_by_filter (no such endpoint appears in
// docs/api-reference.md). Both call sites sat behind an
// `if result.get('status') == 'pending':` guard, which never fires in this
// port: Go's Load already polls to completion by default, so that branch is
// unreachable dead code here and is dropped rather than ported. cleanup below
// is reimplemented with the export-then-delete-by-ID pattern the other
// examples use in place of delete_by_filter.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/jsonlutil"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/runner"
)

func main() {
	f := runner.Parse("evt", os.Args[1:])

	c, err := runner.Client(f)
	if err != nil {
		runner.Fatal(err)
	}
	ctx := context.Background()
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	if f.Cleanup {
		if err := cleanup(ctx, c, f.Prefix); err != nil {
			runner.Fatal(err)
		}
		return
	}
	if err := run(ctx, c, f.Prefix); err != nil {
		runner.Fatal(err)
	}
}

// run walks through the event-dispatch scenarios in the same order as the
// Python original's run_examples.
func run(ctx context.Context, c *turbobulk.Client, prefix string) error {
	runner.Section(os.Stdout, "TurboBulk Event Streams Integration Example")
	fmt.Println()

	// ------------------------------------------------------------------
	// Example 1: Normal load (events dispatched by default)
	// ------------------------------------------------------------------
	runner.Section(os.Stdout, "Example 1: Normal Load (events enabled by default)")
	fmt.Println()
	fmt.Println("When you load data without specifying dispatch_events, events are")
	fmt.Println("dispatched through NetBox's event pipeline by default. This means")
	fmt.Println("any webhooks, event rules, or event stream consumers will see the")
	fmt.Println("bulk operations just like regular API operations.")
	fmt.Println()

	sites := make([]map[string]any, 0, 5)
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("%s-site-%d", prefix, i)
		sites = append(sites, map[string]any{"name": name, "slug": name, "status": "active"})
	}
	path := runner.TempPath(prefix + "_sites.jsonl.gz")
	if err := jsonlutil.Create(sites, path, true); err != nil {
		return err
	}

	fmt.Printf("Loading 5 sites from %s...\n", path)
	result, err := c.Load(ctx, "dcim.site", path)
	if err != nil {
		return err
	}
	fmt.Printf("Loaded %d sites\n", rowsInserted(result))

	if eventJobID := eventDispatchJobID(result); eventJobID != "" {
		fmt.Printf("Event dispatch job: %s\n", eventJobID)
		fmt.Println("  -> Events will be dispatched asynchronously to EVENTS_PIPELINE")
	} else {
		fmt.Println("No event dispatch job ID found (events may be disabled in config)")
	}
	fmt.Println()

	// ------------------------------------------------------------------
	// Example 2: Initial load with events disabled
	// ------------------------------------------------------------------
	runner.Section(os.Stdout, "Example 2: Initial Load (events disabled for performance)")
	fmt.Println()
	fmt.Println("For large initial data loads (10k+ objects), you may want to disable")
	fmt.Println("event dispatch to avoid overwhelming event consumers. Use the")
	fmt.Println("dispatch_events=False parameter:")
	fmt.Println()

	bulkSites := make([]map[string]any, 0, 100)
	for i := 1; i <= 100; i++ {
		name := fmt.Sprintf("%s-bulk-%d", prefix, i)
		bulkSites = append(bulkSites, map[string]any{"name": name, "slug": name, "status": "active"})
	}
	bulkPath := runner.TempPath(prefix + "_bulk.jsonl.gz")
	if err := jsonlutil.Create(bulkSites, bulkPath, true); err != nil {
		return err
	}

	fmt.Println("Loading 100 sites with dispatch_events=False...")
	bulkResult, err := c.Load(ctx, "dcim.site", bulkPath, turbobulk.WithDispatchEvents(false))
	if err != nil {
		return err
	}
	fmt.Printf("Loaded %d sites\n", rowsInserted(bulkResult))

	bulkEventJobID := eventDispatchJobID(bulkResult)
	if bulkEventJobID == "" {
		bulkEventJobID = "None (events disabled)"
	}
	fmt.Printf("Event dispatch job: %s\n", bulkEventJobID)
	fmt.Println()

	// ------------------------------------------------------------------
	// Example 3: Configuration options
	// ------------------------------------------------------------------
	runner.Section(os.Stdout, "Example 3: Configuration Options")
	fmt.Println()
	fmt.Println("TurboBulk provides several configuration options for event dispatch:")
	fmt.Println()
	fmt.Println("PLUGINS_CONFIG = {")
	fmt.Println("    'netbox_turbobulk': {")
	fmt.Println("        'dispatch_events': True,    # Enable/disable globally")
	fmt.Println("        'events_chunk_size': 1000,  # Objects per serialization batch")
	fmt.Println("    }")
	fmt.Println("}")
	fmt.Println()
	fmt.Println("Per-request overrides:")
	fmt.Println("  - dispatch_events=True   -> Always dispatch events")
	fmt.Println("  - dispatch_events=False  -> Never dispatch events")
	fmt.Println("  - dispatch_events=None   -> Use global config (default)")
	fmt.Println()

	// ------------------------------------------------------------------
	// Example 4: Recommended workflow
	// ------------------------------------------------------------------
	runner.Section(os.Stdout, "Example 4: Recommended Workflow")
	fmt.Println()
	fmt.Println("For optimal performance and event handling:")
	fmt.Println()
	fmt.Println("1. Initial data migration:")
	fmt.Println("   client.load('dcim.device', 'migration.jsonl.gz', dispatch_events=False)")
	fmt.Println()
	fmt.Println("2. Ongoing bulk updates:")
	fmt.Println("   client.load('dcim.device', 'updates.jsonl.gz')  # events enabled")
	fmt.Println()
	fmt.Println("3. If event consumer is overloaded:")
	fmt.Println("   - Temporarily set dispatch_events: False in plugin config")
	fmt.Println("   - Or use dispatch_events=False per request")
	fmt.Println()

	runner.Section(os.Stdout, "Event Streams Example Complete")
	return nil
}

// cleanup removes the sites this example created. There is no delete-by-filter
// endpoint, so the IDs are exported first and then deleted by primary key.
func cleanup(ctx context.Context, c *turbobulk.Client, prefix string) error {
	fmt.Printf("Cleaning up objects with prefix '%s'...\n", prefix)

	res, err := c.Export(ctx, "dcim.site",
		turbobulk.WithFilters(map[string]any{"slug__startswith": prefix}),
		turbobulk.WithFields("id"),
		turbobulk.WithForceRefresh(),
	)
	if err != nil {
		return err
	}
	rows, err := jsonlutil.Read(res.Path)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		fmt.Println("No objects to clean up")
		return nil
	}

	// runner.IntField, rather than a direct r["id"].(float64) assertion: JSON
	// numbers always decode as float64, and IntField also guards against a
	// non-integral value rather than silently truncating it.
	ids := make([]int, 0, len(rows))
	for _, r := range rows {
		if id, ok := runner.IntField(r, "id"); ok {
			ids = append(ids, id)
		}
	}

	path := runner.TempPath(prefix + "_cleanup_ids.jsonl.gz")
	if err := jsonlutil.CreatePK(ids, path, true); err != nil {
		return err
	}

	del, err := c.Delete(ctx, "dcim.site", path, turbobulk.WithDispatchEvents(false))
	if err != nil {
		return err
	}
	deleted := 0
	if del.Data != nil {
		deleted = del.Data.RowsDeleted
	}
	fmt.Printf("Deleted %d sites\n", deleted)
	return nil
}

// rowsInserted reports how many rows a load job inserted, defaulting to 0
// when the job result carries no data payload, matching the Python
// original's `result.get('data', {}).get('rows_inserted', 0)`.
func rowsInserted(result *turbobulk.JobResult) int {
	if result.Data == nil {
		return 0
	}
	return result.Data.RowsInserted
}

// eventDispatchJobID reports a load job's event-dispatch job ID, or "" when
// the job result carries no data payload or no such job was created,
// matching the Python original's
// `result.get('data', {}).get('event_dispatch_job_id')`.
func eventDispatchJobID(result *turbobulk.JobResult) string {
	if result.Data == nil {
		return ""
	}
	return result.Data.EventDispatchJobID
}
