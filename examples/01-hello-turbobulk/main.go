// Example 01: TurboBulk Hello World - Bulk Insert 10 Sites
//
// This is the simplest TurboBulk example. It demonstrates:
//   - Creating a TurboBulk client
//   - Generating a JSONL file with site data
//   - Submitting a bulk insert job
//   - Waiting for job completion
//
// Usage:
//
//	go run ./01-hello-turbobulk --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
//
// Prerequisites:
//   - NetBox Cloud or NetBox Enterprise with TurboBulk enabled
//   - API token with dcim.add_site permission
package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/netboxlabs/turbobulk"
	"github.com/netboxlabs/turbobulk/examples/internal/jsonlutil"
	"github.com/netboxlabs/turbobulk/examples/internal/runner"
)

func main() {
	f := runner.Parse("hello", os.Args[1:])
	if f.Count == 0 {
		f.Count = 10
	}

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
	fmt.Printf("\nGenerating %d sites with prefix '%s'...\n", f.Count, f.Prefix)

	sites := make([]map[string]any, 0, f.Count)
	for i := 1; i <= f.Count; i++ {
		name := fmt.Sprintf("%s-dc-%02d", f.Prefix, i)
		sites = append(sites, map[string]any{
			"name":        name,
			"slug":        name,
			"status":      "active",
			"description": fmt.Sprintf("Hello TurboBulk site %d", i),
		})
	}

	// Create JSONL file (gzipped).
	jsonlPath := runner.TempPath("hello_sites.jsonl.gz")
	if err := jsonlutil.Create(sites, jsonlPath, true); err != nil {
		return err
	}
	fmt.Printf("Created JSONL file: %s\n", jsonlPath)

	// Submit bulk load job.
	fmt.Printf("\nSubmitting bulk insert job...\n")
	result, err := c.Load(ctx, "dcim.site", jsonlPath)
	if err != nil {
		return err
	}

	// Print summary.
	rule := strings.Repeat("=", 50)
	fmt.Printf("\n%s\n", rule)
	fmt.Println("SUCCESS!")
	fmt.Println(rule)
	fmt.Printf("Status:       %s\n", result.Status)
	fmt.Printf("Rows:         %s\n", rowsAffected(result))
	fmt.Printf("Duration:     %ss\n", durationSeconds(result))
	fmt.Printf("\nView your sites at: %s/dcim/sites/?q=%s\n", c.BaseURL, f.Prefix)
	return nil
}

// cleanup deletes every site whose name begins with prefix, undoing what run
// created. The --cleanup flag and this function have no Python equivalent:
// the original example had no way to remove what it created, so repeated
// runs against a live NetBox would accumulate sites.
func cleanup(ctx context.Context, c *turbobulk.Client, prefix string) error {
	sites, err := c.RESTGetAll(ctx, "/api/dcim/sites/", url.Values{"name__startswith": {prefix}})
	if err != nil {
		return err
	}
	if len(sites) == 0 {
		fmt.Println("Nothing to clean up.")
		return nil
	}

	ids := make([]int, 0, len(sites))
	for _, site := range sites {
		if id, ok := intField(site, "id"); ok {
			ids = append(ids, id)
		}
	}

	path := runner.TempPath("hello_sites_cleanup.jsonl.gz")
	if err := jsonlutil.CreatePK(ids, path, true); err != nil {
		return err
	}

	fmt.Printf("Deleting %d sites matching prefix %q...\n", len(ids), prefix)
	result, err := c.Delete(ctx, "dcim.site", path)
	if err != nil {
		return err
	}
	fmt.Printf("Deleted %s sites.\n", rowsAffected(result))
	return nil
}

// intField reads a numeric field from a decoded REST object. JSON numbers
// decode to float64, so a direct int assertion would always fail.
func intField(m map[string]any, key string) (int, bool) {
	v, ok := m[key].(float64)
	if !ok {
		return 0, false
	}
	return int(v), true
}

// rowsAffected reports how many rows a job affected, or "N/A" if the job
// result carries no data payload, matching the Python examples' dict.get
// fallback.
func rowsAffected(result *turbobulk.JobResult) string {
	if result.Data == nil {
		return "N/A"
	}
	return strconv.Itoa(result.Data.RowsAffected)
}

// durationSeconds formats a job's duration, or "N/A" if the server did not
// report one.
func durationSeconds(result *turbobulk.JobResult) string {
	if result.DurationSeconds == nil {
		return "N/A"
	}
	return fmt.Sprintf("%g", *result.DurationSeconds)
}
