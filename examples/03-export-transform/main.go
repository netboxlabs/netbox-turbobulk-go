// Example 03: TurboBulk Export-Transform-Reimport (ETL) Workflow
//
// This example demonstrates a common ETL pattern:
//  1. Export existing data from NetBox to JSONL
//  2. Transform the data (modify, enrich, clean)
//  3. Reimport using upsert to update existing records
//
// Use cases:
//   - Bulk status updates
//   - Adding custom field data to existing objects
//   - Migrating data between NetBox instances
//   - Syncing from external systems
//
// Usage:
//
//	go run ./03-export-transform --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
//
// Prerequisites:
//   - Some sites must exist in NetBox
//
// This example takes --filter-prefix in addition to --url and --token, which
// the shared runner.Flags does not carry, so it registers its own FlagSet
// rather than calling runner.Parse.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/netboxlabs/turbobulk"
	"github.com/netboxlabs/turbobulk/examples/internal/jsonlutil"
	"github.com/netboxlabs/turbobulk/examples/internal/runner"
)

func main() {
	fs := flag.NewFlagSet("export-transform", flag.ExitOnError)
	url := fs.String("url", "", "NetBox URL (or set NETBOX_URL)")
	token := fs.String("token", "", "API token (or set NETBOX_TOKEN)")
	filterPrefix := fs.String("filter-prefix", "", "Only process sites with this name prefix")
	// Parse cannot fail: ExitOnError terminates the process on a bad flag.
	_ = fs.Parse(os.Args[1:])

	c, err := runner.Client(runner.Flags{URL: *url, Token: *token})
	if err != nil {
		runner.Fatal(err)
	}
	ctx := context.Background()
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	if err := run(ctx, c, *filterPrefix); err != nil {
		runner.Fatal(err)
	}
}

func run(ctx context.Context, c *turbobulk.Client, filterPrefix string) error {
	// ============================================================
	// Step 1: EXPORT - Get current data from NetBox
	// ============================================================
	fmt.Println()
	runner.Section(os.Stdout, "STEP 1: EXPORT - Fetching site data from NetBox")

	exportOpts := []turbobulk.ExportOption{
		turbobulk.WithFields("id", "name", "slug", "status", "description", "custom_field_data"),
		turbobulk.WithOutputPath(runner.TempPath("sites_export.jsonl.gz")),
	}
	if filterPrefix != "" {
		exportOpts = append(exportOpts, turbobulk.WithFilters(map[string]any{"name__startswith": filterPrefix}))
		fmt.Printf("Filtering sites starting with: %s\n", filterPrefix)
	}

	result, err := c.Export(ctx, "dcim.site", exportOpts...)
	if err != nil {
		return err
	}

	// Read the exported data. jsonlutil.Read detects gzip by magic bytes, not
	// the downloaded file's name.
	data, err := jsonlutil.Read(result.Path)
	if err != nil {
		return err
	}
	rowCount := len(data)
	fmt.Printf("Exported %d sites to %s\n", rowCount, result.Path)

	if rowCount == 0 {
		fmt.Println("No sites found to process. Create some sites first or adjust the filter.")
		return nil
	}

	// Show sample of exported data.
	fmt.Println("\nSample of exported data:")
	for i, row := range data {
		if i >= 3 {
			break
		}
		fmt.Printf("  %v: status=%v\n", row["name"], row["status"])
	}

	// ============================================================
	// Step 2: TRANSFORM - Modify the data
	// ============================================================
	fmt.Println()
	runner.Section(os.Stdout, "STEP 2: TRANSFORM - Modifying data")

	fmt.Println("Transforming records...")
	for _, row := range data {
		transform(row)
	}
	fmt.Printf("Transformed %d records\n", rowCount)

	// ============================================================
	// Step 3: REIMPORT - Upsert back to NetBox
	// ============================================================
	fmt.Println()
	runner.Section(os.Stdout, "STEP 3: REIMPORT - Upserting changes to NetBox")

	// Write transformed data to new JSONL file.
	reimportPath := runner.TempPath("sites_reimport.jsonl.gz")
	if err := jsonlutil.Create(data, reimportPath, true); err != nil {
		return err
	}
	fmt.Printf("Created reimport file: %s\n", reimportPath)

	// Upsert using 'id' as conflict field. This will update existing records
	// matching by ID.
	fmt.Println("Submitting upsert job...")
	loadResult, err := c.Load(ctx, "dcim.site", reimportPath,
		turbobulk.WithMode("upsert"),
		turbobulk.WithConflictFields("id"), // Match on primary key.
	)
	if err != nil {
		return err
	}

	// ============================================================
	// Summary
	// ============================================================
	fmt.Println()
	runner.Section(os.Stdout, "ETL WORKFLOW COMPLETE!")
	fmt.Printf("Status:       %s\n", loadResult.Status)
	fmt.Printf("Rows updated: %s\n", rowsAffected(loadResult))
	fmt.Printf("Duration:     %ss\n", durationSeconds(loadResult))
	fmt.Printf("\nView changes at: %s/dcim/sites/\n", c.BaseURL)

	// Verify changes by re-exporting (optional - main workflow is complete).
	fmt.Printf("\n%s\n", strings.Repeat("-", 40))
	fmt.Println("Verifying changes...")
	if err := verify(ctx, c, data); err != nil {
		fmt.Printf("(Verification step skipped: %v)\n", err)
	}

	return nil
}

// transform applies the example's ETL transformations to row in place:
//  1. Remove internal fields (starting with "_") that shouldn't be
//     reimported.
//  2. Add/update custom field data.
//  3. Update the description.
func transform(row map[string]any) {
	// First, remove internal fields (start with underscore) that shouldn't
	// be reimported. Deleting from a map while ranging over it is safe in
	// Go: a deleted key is simply not produced again.
	for k := range row {
		if strings.HasPrefix(k, "_") {
			delete(row, k)
		}
	}

	// 2a. Add/update custom field data. custom_field_data may arrive as a
	// nested object or, from some export paths, as a JSON string; either is
	// handled, falling back to an empty map if a string fails to parse.
	cf := customFieldMap(row["custom_field_data"])
	cf["etl_processed"] = true
	cf["etl_source"] = "turbobulk-example"
	row["custom_field_data"] = cf

	// 2b. Update descriptions.
	desc, _ := row["description"].(string)
	if desc != "" {
		row["description"] = desc + " [ETL processed]"
	} else {
		row["description"] = "[ETL processed]"
	}

	// 2c. Could also: change status, add tags, modify other fields.
}

// customFieldMap normalizes a custom_field_data value to a map, whether it
// decoded as a nested object, a JSON string, or is missing/nil. A string that
// fails to parse falls back to an empty map, matching the Python's bare
// except on json.JSONDecodeError.
func customFieldMap(v any) map[string]any {
	switch cf := v.(type) {
	case map[string]any:
		return cf
	case string:
		var parsed map[string]any
		if err := json.Unmarshal([]byte(cf), &parsed); err != nil {
			return map[string]any{}
		}
		return parsed
	default:
		return map[string]any{}
	}
}

// verify re-exports the first transformed row and prints it, showing that
// the ETL changes landed. Errors are returned rather than printed so run can
// report "(Verification step skipped: ...)" without aborting, matching the
// Python's bare except around this optional step.
func verify(ctx context.Context, c *turbobulk.Client, data []map[string]any) error {
	id, _ := intField(data[0], "id")

	result, err := c.Export(ctx, "dcim.site",
		turbobulk.WithFilters(map[string]any{"id__in": []int{id}}),
		turbobulk.WithFields("name", "description", "custom_field_data"),
		turbobulk.WithOutputPath(runner.TempPath("sites_verify.jsonl.gz")),
		turbobulk.WithProgress(nil), // verbose=False in the Python original.
	)
	if err != nil {
		return err
	}

	verifyData, err := jsonlutil.Read(result.Path)
	if err != nil {
		return err
	}
	if len(verifyData) == 0 {
		fmt.Println("(Verification export returned no data)")
		return nil
	}

	row := verifyData[0]
	fmt.Println("Sample record after ETL:")
	fmt.Printf("  Name: %v\n", row["name"])
	fmt.Printf("  Description: %v\n", row["description"])
	fmt.Printf("  Custom fields: %v\n", row["custom_field_data"])
	return nil
}

// intField reads a numeric field from a decoded row. JSON numbers decode to
// float64, so a direct int assertion would always fail.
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
	return fmt.Sprintf("%d", result.Data.RowsAffected)
}

// durationSeconds formats a job's duration, or "N/A" if the server did not
// report one.
func durationSeconds(result *turbobulk.JobResult) string {
	if result.DurationSeconds == nil {
		return "N/A"
	}
	return fmt.Sprintf("%g", *result.DurationSeconds)
}
