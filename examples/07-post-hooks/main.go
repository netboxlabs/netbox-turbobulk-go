// Example 07: Post-Operation Hooks
//
// This example demonstrates how to use TurboBulk's post-operation hooks
// to maintain data consistency after bulk operations.
//
// TurboBulk provides TWO types of post-operation processing:
//
//  1. post_hooks (this example): SQL-level batch operations that fix
//     denormalized fields, update counter caches, rebuild search indexes,
//     and trace cable paths. These run as efficient bulk SQL queries after
//     the merge operation.
//
//  2. apply_save_hooks (default: false): Bulk SQL fixups that replicate
//     Django model save() side-effects — location inheritance from racks,
//     custom field defaults, unit normalizations, scope cache fields, etc.
//     Uses bulk SQL for all core NetBox models (near-zero overhead). Falls
//     back to per-object save() only for plugin models with custom
//     overrides.
//
// Both can be used together or independently:
//   - For maximum data consistency: enable both
//   - For maximum performance: disable both (default behavior)
//   - For partial consistency: enable one or the other
//
// Usage:
//
//	go run ./07-post-hooks --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/jsonlutil"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/runner"
)

func main() {
	f := runner.Parse("tb-hooks", os.Args[1:])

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
	if err := run(ctx, c, f); err != nil {
		runner.Fatal(err)
	}
}

func run(ctx context.Context, c *turbobulk.Client, f runner.Flags) error {
	fmt.Println("\nTurboBulk Post-Operation Hooks Demo")
	fmt.Println(strings.Repeat("=", 50))

	// Create a test site first
	fmt.Println("\nCreating test site...")
	if err := createTestSite(ctx, c, f.Prefix); err != nil {
		return err
	}

	siteID, err := getSiteID(ctx, c, f.Prefix+"-hooks-demo")
	if err != nil {
		fmt.Printf("  Failed to create site: %v\n", err)
		return nil
	}
	fmt.Printf("  Created site ID: %d\n", siteID)

	// Run examples
	if _, err := exampleWithHooks(ctx, c, siteID, f.Prefix); err != nil {
		return err
	}
	if _, err := exampleWithoutHooks(ctx, c, siteID, f.Prefix); err != nil {
		return err
	}
	exampleSelectiveHooks()

	fmt.Println("\n" + strings.Repeat("=", 50))
	fmt.Println("Demo complete!")
	fmt.Println("\nTo clean up test data, run: go run ./07-post-hooks --cleanup")
	return nil
}

// createTestSite creates a test site for the example.
func createTestSite(ctx context.Context, c *turbobulk.Client, prefix string) error {
	name := prefix + "-hooks-demo"
	row := map[string]any{
		"name":   name,
		"slug":   name,
		"status": "active",
	}

	path := runner.TempPath("hooks_demo_site.jsonl.gz")
	if err := jsonlutil.Create([]map[string]any{row}, path, true); err != nil {
		return err
	}

	_, err := c.Load(ctx, "dcim.site", path, turbobulk.WithProgress(nil))
	return err
}

// getSiteID looks up a site's ID by name.
func getSiteID(ctx context.Context, c *turbobulk.Client, name string) (int, error) {
	sites, err := c.RESTGet(ctx, "/api/dcim/sites/", url.Values{"name": {name}})
	if err != nil {
		return 0, err
	}
	if results, ok := sites["results"].([]any); ok && len(results) > 0 {
		if row, ok := results[0].(map[string]any); ok {
			if id, ok := runner.IntField(row, "id"); ok {
				return id, nil
			}
		}
	}
	return 0, &turbobulk.ValidationError{Msg: fmt.Sprintf("Site not found: %s", name)}
}

// exampleWithHooks demonstrates bulk load with post-hooks enabled.
//
// This is the recommended approach - hooks ensure data consistency.
func exampleWithHooks(ctx context.Context, c *turbobulk.Client, siteID int, prefix string) ([]string, error) {
	fmt.Println("\n--- Example: Bulk Load WITH Hooks (Recommended) ---")

	// Get a device type and role
	deviceTypes, err := c.RESTGet(ctx, "/api/dcim/device-types/", url.Values{"limit": {"1"}})
	if err != nil {
		return nil, err
	}
	deviceTypeResults, _ := deviceTypes["results"].([]any)
	if len(deviceTypeResults) == 0 {
		fmt.Println("  [SKIP] No device types found - cannot create devices")
		return nil, nil
	}
	deviceTypeRow, _ := deviceTypeResults[0].(map[string]any)
	deviceTypeID, _ := runner.IntField(deviceTypeRow, "id")

	roles, err := c.RESTGet(ctx, "/api/dcim/device-roles/", url.Values{"limit": {"1"}})
	if err != nil {
		return nil, err
	}
	roleResults, _ := roles["results"].([]any)
	if len(roleResults) == 0 {
		fmt.Println("  [SKIP] No device roles found - cannot create devices")
		return nil, nil
	}
	roleRow, _ := roleResults[0].(map[string]any)
	roleID, _ := runner.IntField(roleRow, "id")

	// Create devices with all hooks enabled (default)
	devices := make([]string, 5)
	rows := make([]map[string]any, 0, 5)
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("%s-device-%d", prefix, i)
		devices[i-1] = name
		rows = append(rows, map[string]any{
			"name":           name,
			"site_id":        siteID,
			"device_type_id": deviceTypeID,
			"role_id":        roleID,
			"status":         "active",
		})
	}

	path := runner.TempPath("hooks_demo_devices.jsonl.gz")
	if err := jsonlutil.Create(rows, path, true); err != nil {
		return nil, err
	}

	fmt.Println("  Creating 5 devices with ALL hooks enabled...")
	result, err := c.Load(ctx, "dcim.device", path,
		// post_hooks: SQL-level batch fixups for denormalized fields, search, counters
		turbobulk.WithPostHooks(map[string]bool{
			"fix_denormalized":     true,
			"rebuild_search_index": true,
			"fix_counters":         true,
		}),
		// apply_save_hooks: bulk SQL fixups for computed fields (default: false)
		// Handles location inheritance, custom field defaults, unit normalizations
		turbobulk.WithApplySaveHooks(true), // Explicitly enable
		turbobulk.WithProgress(nil),
	)
	if err != nil {
		return nil, err
	}

	// Check the hook results. Printed in the fixed order the hooks were
	// requested above, rather than by ranging over result.Data.PostHooks
	// directly — Go map iteration order is randomized, and the Python
	// original's dict preserved the order the server's JSON response used.
	fmt.Printf("  Inserted: %s rows\n", insertedRows(result))
	fmt.Println("  Hook results:")
	for _, hookName := range []string{"fix_denormalized", "rebuild_search_index", "fix_counters"} {
		status := "FAILED"
		if result.Data != nil && result.Data.PostHooks[hookName].Success {
			status = "OK"
		}
		fmt.Printf("    - %s: %s\n", hookName, status)
	}

	return devices, nil
}

// exampleWithoutHooks demonstrates bulk load with hooks disabled.
//
// Use this for performance during large imports, but be aware that you'll
// need to manually handle consistency afterward.
func exampleWithoutHooks(ctx context.Context, c *turbobulk.Client, siteID int, prefix string) ([]string, error) {
	fmt.Println("\n--- Example: Bulk Load WITHOUT Hooks (Performance Mode) ---")
	fmt.Println("  Use this for large imports where you'll rebuild indexes afterward.")

	// Create a simple test - just sites (no FK dependencies to worry about)
	sites := make([]string, 10)
	rows := make([]map[string]any, 0, 10)
	for i := 1; i <= 10; i++ {
		name := fmt.Sprintf("%s-perf-site-%d", prefix, i)
		sites[i-1] = name
		rows = append(rows, map[string]any{
			"name":   name,
			"slug":   strings.ToLower(name),
			"status": "active",
		})
	}

	path := runner.TempPath("hooks_demo_perf_sites.jsonl.gz")
	if err := jsonlutil.Create(rows, path, true); err != nil {
		return nil, err
	}

	fmt.Println("  Creating 10 sites with ALL hooks DISABLED...")
	start := time.Now()

	result, err := c.Load(ctx, "dcim.site", path,
		turbobulk.WithPostHooks(map[string]bool{
			"fix_denormalized":     false, // Skip for sites (not needed anyway)
			"rebuild_search_index": false, // Will rebuild manually after
			"fix_counters":         false, // Skip counter updates
		}),
		turbobulk.WithApplySaveHooks(false), // Skip Django save() side-effects
		turbobulk.WithProgress(nil),
	)
	if err != nil {
		return nil, err
	}

	elapsed := time.Since(start).Seconds()

	fmt.Printf("  Inserted: %s rows in %.2fs\n", insertedRows(result), elapsed)
	fmt.Println("  Note: Search index NOT updated - objects won't appear in search")
	fmt.Println("  Run './manage.py reindex --lazy' to rebuild search index")

	return sites, nil
}

// exampleSelectiveHooks demonstrates selective hook usage based on the
// operation type. It makes no API calls, matching the Python original.
func exampleSelectiveHooks() {
	fmt.Println("\n--- Example: Selective Hooks (Best Practice) ---")
	fmt.Println("  Enable only the hooks relevant to your operation.")

	fmt.Println("\n  Scenario 1: Importing sites (no FK relationships)")
	fmt.Println("  -> Only rebuild_search_index is useful")
	fmt.Println("  -> fix_denormalized and fix_counters don't apply to sites")
	fmt.Println(`
    c.Load(ctx, "dcim.site", "sites.jsonl.gz", turbobulk.WithPostHooks(map[string]bool{
        "rebuild_search_index": true,
        "fix_denormalized":     false, // Sites have no denormalized fields
        "fix_counters":         false, // No counter caches on sites
    }))
    `)

	fmt.Println("  Scenario 2: Importing devices (with components)")
	fmt.Println("  -> fix_denormalized needed to update component site assignments")
	fmt.Println("  -> fix_counters updates interface/module counts")
	fmt.Println(`
    c.Load(ctx, "dcim.device", "devices.jsonl.gz", turbobulk.WithPostHooks(map[string]bool{
        "rebuild_search_index": true,
        "fix_denormalized":     true, // Important for components
        "fix_counters":         true, // Update interface counts
    }))
    `)

	fmt.Println("  Scenario 3: Importing cables")
	fmt.Println("  -> rebuild_cable_paths is critical for connectivity")
	fmt.Println(`
    c.Load(ctx, "dcim.cable", "cables.jsonl.gz", turbobulk.WithPostHooks(map[string]bool{
        "rebuild_search_index": true,
        "rebuild_cable_paths":  true, // Essential for cable tracing
        "fix_denormalized":     false,
        "fix_counters":         false,
    }))
    `)

	fmt.Println("  Scenario 4: Large multi-stage import (maximum performance)")
	fmt.Println("  -> Disable search index and save hooks during import")
	fmt.Println("  -> Keep fix_denormalized for FK consistency")
	fmt.Println("  -> Rebuild search index once at the end")
	fmt.Println(`
    // Stage 1: Import sites (no computed fields to worry about)
    c.Load(ctx, "dcim.site", "sites.jsonl.gz",
        turbobulk.WithPostHooks(map[string]bool{"rebuild_search_index": false}),
        turbobulk.WithApplySaveHooks(false))

    // Stage 2: Import devices (keep save hooks for location inheritance)
    c.Load(ctx, "dcim.device", "devices.jsonl.gz",
        turbobulk.WithPostHooks(map[string]bool{"rebuild_search_index": false, "fix_denormalized": true}),
        turbobulk.WithApplySaveHooks(true)) // Needed for location, CF defaults

    // Stage 3: Import interfaces
    c.Load(ctx, "dcim.interface", "interfaces.jsonl.gz",
        turbobulk.WithPostHooks(map[string]bool{"rebuild_search_index": false, "fix_counters": true}),
        turbobulk.WithApplySaveHooks(false))

    // Final: Rebuild search index once
    // Run: ./manage.py reindex --lazy
    `)
}

// cleanup deletes the devices and site created by run, matching the Python
// original's --cleanup flag.
func cleanup(ctx context.Context, c *turbobulk.Client, prefix string) error {
	fmt.Println("\n--- Cleanup ---")

	// Find all test sites
	sites, err := c.RESTGetAll(ctx, "/api/dcim/sites/", url.Values{"name__startswith": {prefix}})
	if err != nil {
		return err
	}
	siteIDs := ids(sites)

	// Find all test devices
	devices, err := c.RESTGetAll(ctx, "/api/dcim/devices/", url.Values{"name__startswith": {prefix}})
	if err != nil {
		return err
	}
	deviceIDs := ids(devices)

	// Delete devices first (they reference sites)
	if len(deviceIDs) > 0 {
		path := runner.TempPath("hooks_demo_devices_cleanup.jsonl.gz")
		if err := jsonlutil.CreatePK(deviceIDs, path, true); err != nil {
			return err
		}

		// WithPostHooks on Delete has no Python equivalent: the Python client
		// only ever exposed post_hooks on load, even though the server
		// accepts it on delete too. Rebuilding the search index here is a
		// natural fit — it keeps the devices just deleted from lingering in
		// search results, the same consistency concern example_without_hooks
		// calls out for load.
		result, err := c.Delete(ctx, "dcim.device", path,
			turbobulk.WithPostHooks(map[string]bool{"rebuild_search_index": true}),
			turbobulk.WithProgress(nil),
		)
		if err != nil {
			return err
		}
		fmt.Printf("  Deleted %d devices\n", deletedRows(result))
	}

	// Delete sites
	if len(siteIDs) > 0 {
		path := runner.TempPath("hooks_demo_sites_cleanup.jsonl.gz")
		if err := jsonlutil.CreatePK(siteIDs, path, true); err != nil {
			return err
		}

		result, err := c.Delete(ctx, "dcim.site", path, turbobulk.WithProgress(nil))
		if err != nil {
			return err
		}
		fmt.Printf("  Deleted %d sites\n", deletedRows(result))
	}

	if len(siteIDs) == 0 && len(deviceIDs) == 0 {
		fmt.Println("  No test data to clean up")
	}
	return nil
}

// ids extracts the "id" field from every row, matching a Python list
// comprehension over REST results. JSON numbers decode to float64, so this
// goes through runner.IntField rather than an int type assertion.
func ids(rows []map[string]any) []int {
	out := make([]int, 0, len(rows))
	for _, row := range rows {
		if id, ok := runner.IntField(row, "id"); ok {
			out = append(out, id)
		}
	}
	return out
}

// insertedRows reports how many rows a load job inserted, or "N/A" if the
// job result carries no data payload, matching the Python original's
// dict.get(..., 'N/A') fallback.
func insertedRows(result *turbobulk.JobResult) string {
	if result.Data == nil {
		return "N/A"
	}
	return strconv.Itoa(result.Data.RowsInserted)
}

// deletedRows reports how many rows a delete job removed, defaulting to 0
// when the job result carries no data payload, matching the Python
// original's dict.get(..., 0) fallback.
func deletedRows(result *turbobulk.JobResult) int {
	if result.Data == nil {
		return 0
	}
	return result.Data.RowsDeleted
}
