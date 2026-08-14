// Example 10: Validation Best Practices
//
// This example demonstrates TurboBulk's validation system for safe bulk
// operations.
//
// Key concepts:
//  1. WithDryRun: Validate data without committing
//  2. validation_mode: auto (default), full, none
//  3. Pre-validation for IP addresses and prefixes
//  4. Handling validation errors
//
// Validation modes:
//   - auto: Pre-validation for ipam.ipaddress and ipam.prefix (inet-based rules)
//   - full: Django full_clean() on each row (slower but catches all issues)
//   - none: Skip pre-validation (fastest, use for trusted data only)
//
// Usage:
//
//	go run ./10-validation-best-practices --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/jsonlutil"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/runner"
)

func main() {
	f := runner.Parse("tb-val", os.Args[1:])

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
	fmt.Println("\nTurboBulk Validation Best Practices Demo")
	fmt.Println(strings.Repeat("=", 50))

	if err := exampleDryRunValidation(ctx, c, f.Prefix); err != nil {
		return err
	}
	if err := exampleValidationModes(ctx, c, f.Prefix); err != nil {
		return err
	}
	if err := exampleHandlingValidationErrors(ctx, c, f.Prefix); err != nil {
		return err
	}
	exampleComplexModels()
	exampleMigrationWorkflow()

	fmt.Println("\n" + strings.Repeat("=", 50))
	fmt.Println("Demo complete!")
	fmt.Println("\nTo clean up test data, run: go run ./10-validation-best-practices --cleanup")

	fmt.Println("\nKey takeaways:")
	fmt.Println("  1. Use WithDryRun before loading important data")
	fmt.Println("  2. Use validation_mode='full' for complex models (cables, devices)")
	fmt.Println("  3. Use validation_mode='none' only for trusted/pre-validated data")
	fmt.Println("  4. Check pre_validation results in job output for warnings")

	return nil
}

// exampleDryRunValidation demonstrates using a dry run for pre-flight
// validation: the safest way to check data before loading it for real.
func exampleDryRunValidation(ctx context.Context, c *turbobulk.Client, prefix string) error {
	fmt.Println("\n--- Example: Dry-Run Validation ---")
	fmt.Println("  Use a dry run to validate data before committing.")

	rows := []map[string]any{
		{"name": prefix + "-dryrun-site-1", "slug": prefix + "-dryrun-site-1", "status": "active"},
		{"name": prefix + "-dryrun-site-2", "slug": prefix + "-dryrun-site-2", "status": "planned"},
	}
	path := runner.TempPath("validation_dryrun_sites.jsonl.gz")
	if err := jsonlutil.Create(rows, path, true); err != nil {
		return err
	}

	fmt.Println("  Validating 2 sites with a dry run...")

	// c.Validate is Load with dry-run forced on, so this call is equivalent
	// to c.Load(ctx, "dcim.site", path, turbobulk.WithDryRun()).
	result, err := c.Validate(ctx, "dcim.site", path, turbobulk.WithProgress(nil))
	if err != nil {
		return err
	}

	data := result.Data
	validationPassed := result.Status == turbobulk.StatusCompleted && data != nil && data.Valid && len(data.Errors) == 0

	if validationPassed {
		// The dry-run response reports the validated row count as "rows"
		// (see docs/api-reference.md's dry-run examples), not
		// "rows_processed" or "rows_validated" as the Python original
		// guessed.
		fmt.Printf("  Validation PASSED: %d rows validated\n", data.Rows)
		fmt.Println("  Data is valid - safe to load without a dry run")
	} else {
		fmt.Println("  Validation FAILED")
		switch {
		case data != nil && len(data.Errors) > 0:
			// The shape of each entry is unspecified anywhere in the API
			// reference, so each is printed raw rather than assuming a
			// structure (e.g. a "message" field) it may not have.
			for _, e := range data.Errors {
				fmt.Printf("    Error: %v\n", e)
			}
		case data != nil:
			fmt.Printf("    Error: %v\n", data.Error)
		}
	}

	if validationPassed {
		fmt.Println("\n  Since validation passed, loading for real...")
		loadResult, err := c.Load(ctx, "dcim.site", path, turbobulk.WithProgress(nil))
		if err != nil {
			return err
		}
		inserted := 0
		if loadResult.Data != nil {
			inserted = loadResult.Data.RowsInserted
		}
		fmt.Printf("  Loaded: %d rows\n", inserted)
	} else {
		fmt.Println("\n  Skipping actual load since validation failed.")
		fmt.Println("  In practice, fix your data and retry.")
	}

	return nil
}

// exampleValidationModes describes the three validation modes and then loads
// one site with validation_mode='auto', the default, to show the mode's
// pre_validation reporting in practice — matching the Python original, which
// likewise only exercised 'auto' with a real request and covered 'full' and
// 'none' in the printed workflow samples of exampleComplexModels and
// exampleMigrationWorkflow below.
func exampleValidationModes(ctx context.Context, c *turbobulk.Client, prefix string) error {
	fmt.Println("\n--- Example: Validation Modes ---")

	fmt.Println("\n  validation_mode='auto' (default):")
	fmt.Println("    - Pre-validation runs for ipam.ipaddress and ipam.prefix")
	fmt.Println("    - Other models rely on database constraints")
	fmt.Println("    - Best balance of safety and performance")

	fmt.Println("\n  validation_mode='full':")
	fmt.Println("    - Django full_clean() on each row")
	fmt.Println("    - Catches all validation issues")
	fmt.Println("    - ~30-60x slower than 'auto'")
	fmt.Println("    - Use for complex models: cables, devices with rack positions")

	fmt.Println("\n  validation_mode='none':")
	fmt.Println("    - Skip all pre-validation")
	fmt.Println("    - Only database constraints apply")
	fmt.Println("    - Maximum speed for trusted data")
	fmt.Println("    - Use for migrations from trusted sources")

	// Demonstrate with a site.
	rows := []map[string]any{
		{"name": prefix + "-mode-test-1", "slug": prefix + "-mode-test-1", "status": "active"},
	}
	path := runner.TempPath("validation_mode_site.jsonl.gz")
	if err := jsonlutil.Create(rows, path, true); err != nil {
		return err
	}

	fmt.Println("\n  Loading site with validation_mode='auto'...")
	result, err := c.Load(ctx, "dcim.site", path, turbobulk.WithValidationMode(turbobulk.ValidationModeAuto), turbobulk.WithProgress(nil))
	if err != nil {
		return err
	}

	if rules, ok := preValidationRulesRun(result.Data); ok {
		fmt.Printf("    Pre-validation ran: %v\n", rules)
	} else {
		fmt.Println("    Pre-validation skipped (no rules for dcim.site)")
	}
	inserted := 0
	if result.Data != nil {
		inserted = result.Data.RowsInserted
	}
	fmt.Printf("    Inserted: %d rows\n", inserted)

	return nil
}

// preValidationRulesRun reads the rules_run entry of a job's pre_validation
// field. pre_validation is not one of JobData's modeled fields — like
// res.Data.Errors, the API reference does not specify its shape — so it is
// decoded from Raw rather than invented as a typed field. ok is false when
// pre-validation did not run, matching the Python original's dict.get(...,
// {}) treating a missing key as "no rules for this model".
func preValidationRulesRun(data *turbobulk.JobData) (rulesRun []any, ok bool) {
	if data == nil {
		return nil, false
	}
	raw, present := data.Raw["pre_validation"]
	if !present {
		return nil, false
	}
	var preVal map[string]any
	if err := json.Unmarshal(raw, &preVal); err != nil || len(preVal) == 0 {
		return nil, false
	}
	rulesRun, _ = preVal["rules_run"].([]any)
	return rulesRun, true
}

// exampleHandlingValidationErrors demonstrates handling a pre-validation
// failure by attempting to validate a device with a foreign key (site_id)
// that does not exist.
//
// The Python original checked result['status'] == 'errored' after an
// unguarded call to client.validate(), but per docs/api-reference.md's own
// example of exactly this scenario (a foreign key referencing a row that
// doesn't exist), the job's status for this case is "errored" — and both the
// Python client and this one raise rather than return normally when a job
// ends in that state (see turbobulk.JobFailedError). The unguarded call would
// therefore crash the whole demo before it reached the two examples after
// this one. This is fixed here by catching *turbobulk.JobFailedError and
// reporting its Result.Data.Error fields — the same fields the Python
// intended to print — instead of reproducing the crash.
func exampleHandlingValidationErrors(ctx context.Context, c *turbobulk.Client, prefix string) error {
	fmt.Println("\n--- Example: Handling Validation Errors ---")
	fmt.Println("  Pre-validation provides user-friendly error messages.")

	// Get a site to use.
	sites, err := c.RESTGet(ctx, "/api/dcim/sites/", url.Values{"limit": {"1"}})
	if err != nil {
		return err
	}
	siteResults, _ := sites["results"].([]any)
	if len(siteResults) == 0 {
		fmt.Println("  [SKIP] No sites found - cannot demonstrate device validation")
		return nil
	}

	// Get a device type and role.
	deviceTypes, err := c.RESTGet(ctx, "/api/dcim/device-types/", url.Values{"limit": {"1"}})
	if err != nil {
		return err
	}
	deviceTypeResults, _ := deviceTypes["results"].([]any)
	if len(deviceTypeResults) == 0 {
		fmt.Println("  [SKIP] No device types found")
		return nil
	}
	deviceTypeRow, _ := deviceTypeResults[0].(map[string]any)
	deviceTypeID, _ := runner.IntField(deviceTypeRow, "id")

	roles, err := c.RESTGet(ctx, "/api/dcim/device-roles/", url.Values{"limit": {"1"}})
	if err != nil {
		return err
	}
	roleResults, _ := roles["results"].([]any)
	if len(roleResults) == 0 {
		fmt.Println("  [SKIP] No device roles found")
		return nil
	}
	roleRow, _ := roleResults[0].(map[string]any)
	roleID, _ := runner.IntField(roleRow, "id")

	// Create device with invalid data (site_id that doesn't exist).
	rows := []map[string]any{{
		"name":           prefix + "-invalid-device",
		"site_id":        999999, // Invalid site ID.
		"device_type_id": deviceTypeID,
		"role_id":        roleID,
		"status":         "active",
	}}
	path := runner.TempPath("validation_invalid_device.jsonl.gz")
	if err := jsonlutil.Create(rows, path, true); err != nil {
		return err
	}

	fmt.Println("  Attempting to load device with invalid site_id=999999...")

	result, err := c.Validate(ctx, "dcim.device", path, turbobulk.WithProgress(nil))

	var jobErr *turbobulk.JobError
	errored := false
	if err != nil {
		var jf *turbobulk.JobFailedError
		if !errors.As(err, &jf) {
			return err
		}
		errored = true
		if jf.Result != nil && jf.Result.Data != nil {
			jobErr = jf.Result.Data.Error
		}
	} else if result.Data != nil {
		jobErr = result.Data.Error
	}

	if errored || jobErr != nil {
		errType, msg, suggestion := "unknown", "N/A", "N/A"
		if jobErr != nil {
			if jobErr.ErrorType != "" {
				errType = jobErr.ErrorType
			}
			if jobErr.Message != "" {
				msg = jobErr.Message
			}
			if jobErr.Suggestion != "" {
				suggestion = jobErr.Suggestion
			}
		}
		fmt.Println("  Validation FAILED (expected):")
		fmt.Printf("    Error type: %s\n", errType)
		fmt.Printf("    Message: %s\n", msg)
		fmt.Printf("    Suggestion: %s\n", suggestion)
	} else {
		fmt.Printf("  Result: %+v\n", result)
	}

	return nil
}

// exampleComplexModels prints best practices for complex models — Cables and
// Devices with rack positions — that need extra validation care. It makes no
// API calls, matching the Python original.
func exampleComplexModels() {
	fmt.Println("\n--- Example: Complex Models Best Practices ---")
	fmt.Println("  Complex models (Cables, Devices with rack positions) need extra care.")

	fmt.Println("\n  Recommendations for complex models:")
	fmt.Println("  1. Always use a dry run first")
	fmt.Println("  2. Use validation_mode='full' for complete Django validation")
	fmt.Println("  3. Use REST API for operations under 1,000 objects")

	fmt.Println("\n  Example workflow for IP Address loading:")
	fmt.Println(`
    // Step 1: Validate with a dry run — c.Validate is Load with dry-run
    // forced on, equivalent to c.Load(ctx, model, path, turbobulk.WithDryRun()).
    result, err := c.Validate(ctx, "ipam.ipaddress", "ips.parquet")
    if result.Data != nil && result.Data.Error != nil {
        fmt.Println("Validation failed:", result.Data.Error)
        return
    }

    // Step 2: Load - pre-validation catches network/broadcast and VRF issues
    result, err = c.Load(ctx, "ipam.ipaddress", "ips.parquet")

    // Step 3: Check pre-validation results (see preValidationRulesRun above —
    // pre_validation is not a modeled JobData field)
    `)

	fmt.Println("\n  Example workflow for Cable loading:")
	fmt.Println(`
    // Cables are complex - always validate first
    result, err := c.Validate(ctx, "dcim.cable", "cables.parquet")
    if result.Data != nil && result.Data.Error != nil {
        fmt.Println("Validation failed:", result.Data.Error)
        return
    }

    // For cables, use full validation to catch profile issues
    result, err = c.Load(ctx, "dcim.cable", "cables.parquet",
        turbobulk.WithValidationMode(turbobulk.ValidationModeFull), // Complete Django validation
        turbobulk.WithPostHooks(map[string]bool{"rebuild_cable_paths": true}),
    )
    `)
}

// exampleMigrationWorkflow prints best practices for large migrations from a
// trusted source. It makes no API calls, matching the Python original.
func exampleMigrationWorkflow() {
	fmt.Println("\n--- Example: Migration from Trusted Source ---")
	fmt.Println("  For migrations from a trusted NetBox instance, you can skip validation.")

	fmt.Println("\n  Workflow:")
	fmt.Println(`
    // Step 1: Export from source NetBox
    sourceClient, _ := turbobulk.New(
        turbobulk.WithBaseURL("https://source-netbox.example.com"),
        turbobulk.WithToken("..."),
    )
    result, err := sourceClient.Export(ctx, "dcim.site")

    // Step 2: Load to destination with validation_mode='none'
    // (Data is trusted - it passed validation on source)
    destClient, _ := turbobulk.New(
        turbobulk.WithBaseURL("https://dest-netbox.example.com"),
        turbobulk.WithToken("..."),
    )
    loadResult, err := destClient.Load(ctx, "dcim.site", result.Path,
        turbobulk.WithValidationMode(turbobulk.ValidationModeNone),  // Skip validation for speed
        turbobulk.WithCreateChangelogs(false), // Optional: skip audit for migration
    )
    `)

	fmt.Println("\n  When to use validation_mode='none':")
	fmt.Println("    - Data exported from another NetBox")
	fmt.Println("    - Data from a trusted ETL pipeline with its own validation")
	fmt.Println("    - Re-loading data that was previously validated")
	fmt.Println("    - Performance-critical batch jobs with pre-validated data")
}

// cleanup deletes the sites created by run, matching the Python original's
// --cleanup flag. Unlike the Python original, which fetched only a single
// page of matching sites, this uses RESTGetAll — the same deviation example
// 07's cleanup makes for the same reason: a --cleanup flag exists to remove
// everything a demo run left behind, not just the first page of it.
func cleanup(ctx context.Context, c *turbobulk.Client, prefix string) error {
	fmt.Println("\n--- Cleanup ---")

	sites, err := c.RESTGetAll(ctx, "/api/dcim/sites/", url.Values{"name__startswith": {prefix}})
	if err != nil {
		return err
	}
	siteIDs := ids(sites)

	if len(siteIDs) == 0 {
		fmt.Println("  No test data to clean up")
		return nil
	}

	path := runner.TempPath("validation_cleanup_sites.jsonl.gz")
	if err := jsonlutil.CreatePK(siteIDs, path, true); err != nil {
		return err
	}

	result, err := c.Delete(ctx, "dcim.site", path, turbobulk.WithProgress(nil))
	if err != nil {
		return err
	}
	deleted := 0
	if result.Data != nil {
		deleted = result.Data.RowsDeleted
	}
	fmt.Printf("  Deleted %d sites\n", deleted)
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
