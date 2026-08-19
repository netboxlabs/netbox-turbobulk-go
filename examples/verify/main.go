// Verify: TurboBulk Installation Verification
//
// Checks that TurboBulk is properly installed and configured in NetBox:
//  1. API connection      - c.Models lists the models TurboBulk can operate on
//  2. Model schema         - c.ModelSchema introspects dcim.site
//  3. Template generation  - c.Template builds a starter row for dcim.site
//  4. Dry-run validation   - c.Validate checks a row without committing it
//  5. Test data (optional) - a real insert and delete, gated by --test-data
//
// Exits non-zero if any check fails, so this can be used as a CI smoke test
// for a TurboBulk deployment.
//
// Usage:
//
//	go run ./verify --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
//	# Also exercise a real insert and delete of three throwaway sites:
//	go run ./verify --test-data
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
//
// This program takes --test-data, which has no equivalent in the shared
// runner.Flags, so it registers its own FlagSet rather than calling
// runner.Parse. It also builds its client directly with turbobulk.New rather
// than runner.Client: every check here calls a client method directly and
// prints its own pass/fail line, so the verbose job-progress logging
// runner.Client installs would only add noise between the lines this program
// prints itself — matching the Python original, which never enabled verbose
// output in this script either.
//
// The Python original skipped the dry-run and test-data checks with a
// "[SKIP] pyarrow not installed" message when the optional pyarrow dependency
// was missing. This module always carries jsonlutil, so there is no optional
// dependency to be missing, and no equivalent skip case: both checks always
// run.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/jsonlutil"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/runner"
)

func main() {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	nbURL := fs.String("url", "", "NetBox URL (or set NETBOX_URL)")
	token := fs.String("token", "", "API token (or set NETBOX_TOKEN)")
	testData := fs.Bool("test-data", false, "Create and delete test data to verify full functionality")
	// Parse cannot fail: ExitOnError terminates the process on a bad flag,
	// and handles --help/-h by printing usage and exiting before any server
	// is contacted.
	_ = fs.Parse(os.Args[1:])

	fmt.Println("TurboBulk Installation Verification")
	fmt.Println(strings.Repeat("=", 40))
	fmt.Println()

	c, err := turbobulk.New(clientOpts(*nbURL, *token)...)
	if err != nil {
		fmt.Printf("Configuration error: %v\n", err)
		fmt.Println()
		fmt.Println("Set NETBOX_URL and NETBOX_TOKEN environment variables, or use --url and --token")
		os.Exit(1)
	}
	fmt.Printf("Target: %s\n", c.BaseURL)
	fmt.Println()

	ctx := context.Background()
	var results []bool

	fmt.Println("1. API Connection")
	results = append(results, verifyConnection(ctx, c))

	fmt.Println("\n2. Model Schema")
	results = append(results, verifyModelSchema(ctx, c))

	fmt.Println("\n3. Template Generation")
	results = append(results, verifyTemplateGeneration(ctx, c))

	fmt.Println("\n4. Dry-Run Validation")
	results = append(results, verifyDryRun(ctx, c))

	if *testData {
		fmt.Println("\n5. Test Data (Insert/Delete)")
		results = append(results, verifyTestData(ctx, c))
	}

	fmt.Println()
	fmt.Println(strings.Repeat("=", 40))

	passed := 0
	for _, r := range results {
		if r {
			passed++
		}
	}
	total := len(results)

	if passed == total {
		fmt.Printf("All %d checks passed! TurboBulk is ready to use.\n", total)
		os.Exit(0)
	}
	fmt.Printf("%d/%d checks passed. Please resolve the issues above.\n", passed, total)
	os.Exit(1)
}

// clientOpts builds the ClientOption slice for turbobulk.New, omitting
// WithBaseURL/WithToken when the corresponding flag is empty so New falls
// back to NETBOX_URL/NETBOX_TOKEN.
func clientOpts(nbURL, token string) []turbobulk.ClientOption {
	var opts []turbobulk.ClientOption
	if nbURL != "" {
		opts = append(opts, turbobulk.WithBaseURL(nbURL))
	}
	if token != "" {
		opts = append(opts, turbobulk.WithToken(token))
	}
	return opts
}

// checkMark returns the pass/fail marker printed at the start of every
// result line.
func checkMark(passed bool) string {
	if passed {
		return "[OK]"
	}
	return "[FAIL]"
}

// verifyConnection checks basic API connectivity by listing models.
func verifyConnection(ctx context.Context, c *turbobulk.Client) bool {
	models, err := c.Models(ctx)
	if err != nil {
		fmt.Printf("  %s Cannot connect to API: %v\n", checkMark(false), err)
		return false
	}
	fmt.Printf("  %s API accessible, found %d models\n", checkMark(true), len(models))
	return true
}

// verifyModelSchema checks that schema introspection works for dcim.site.
func verifyModelSchema(ctx context.Context, c *turbobulk.Client) bool {
	schema, err := c.ModelSchema(ctx, "dcim.site")
	if err != nil {
		fmt.Printf("  %s Schema introspection failed: %v\n", checkMark(false), err)
		return false
	}
	fmt.Printf("  %s Schema introspection works (%d fields in dcim.site)\n", checkMark(true), len(schema.Fields))
	return true
}

// verifyTemplateGeneration checks that a starter row can be built for
// dcim.site and that it carries the required name and slug fields.
//
// The Python original printed the first five keys in the dict's insertion
// order, which followed the schema's field order. c.Template returns a Go
// map, whose iteration order is randomized, so the keys are sorted here
// before truncating to five — deterministic output in place of an order this
// port has no way to reproduce.
func verifyTemplateGeneration(ctx context.Context, c *turbobulk.Client) bool {
	tmpl, err := c.Template(ctx, "dcim.site")
	if err != nil {
		fmt.Printf("  %s Template generation failed: %v\n", checkMark(false), err)
		return false
	}

	_, hasName := tmpl["name"]
	_, hasSlug := tmpl["slug"]
	if !hasName || !hasSlug {
		fmt.Printf("  %s Template missing required fields\n", checkMark(false))
		return false
	}

	keys := make([]string, 0, len(tmpl))
	for k := range tmpl {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) > 5 {
		keys = keys[:5]
	}
	fmt.Printf("  %s Template generation works (fields: %v...)\n", checkMark(true), keys)
	return true
}

// verifyDryRun checks that a dry-run validation completes for a single
// well-formed site.
func verifyDryRun(ctx context.Context, c *turbobulk.Client) bool {
	rows := []map[string]any{
		{"name": "verify-test-site", "slug": "verify-test-site", "status": "active"},
	}
	path := runner.TempPath("verify_dryrun_site.jsonl.gz")
	if err := jsonlutil.Create(rows, path, true); err != nil {
		fmt.Printf("  %s Dry-run validation failed: %v\n", checkMark(false), err)
		return false
	}
	defer os.Remove(path)

	result, err := c.Validate(ctx, "dcim.site", path, turbobulk.WithProgress(nil))
	if err != nil {
		fmt.Printf("  %s Dry-run validation failed: %v\n", checkMark(false), err)
		return false
	}

	data := result.Data
	switch {
	case data != nil && (data.Valid || data.DryRun):
		fmt.Printf("  %s Dry-run validation works\n", checkMark(true))
		return true
	case data != nil && len(data.Errors) > 0:
		// A validation error here is not a failure of the check itself: it
		// shows the dry run is doing its job of catching bad data.
		fmt.Printf("  %s Dry-run validation works (found %d validation errors as expected)\n", checkMark(true), len(data.Errors))
		return true
	default:
		fmt.Printf("  %s Dry-run returned unexpected result: %+v\n", checkMark(false), result)
		return false
	}
}

// verifyTestData inserts three throwaway sites, confirms they exist, and
// deletes them again. It is only run when --test-data is passed, since it is
// the one check that writes real data.
func verifyTestData(ctx context.Context, c *turbobulk.Client) bool {
	prefix := fmt.Sprintf("tb-verify-%d", time.Now().Unix())

	rows := []map[string]any{
		{"name": prefix + "-1", "slug": prefix + "-1", "status": "active"},
		{"name": prefix + "-2", "slug": prefix + "-2", "status": "active"},
		{"name": prefix + "-3", "slug": prefix + "-3", "status": "active"},
	}
	insertPath := runner.TempPath("verify_test_sites.jsonl.gz")
	if err := jsonlutil.Create(rows, insertPath, true); err != nil {
		fmt.Printf("  %s Test data verification failed: %v\n", checkMark(false), err)
		return false
	}
	defer os.Remove(insertPath)

	result, err := c.Load(ctx, "dcim.site", insertPath, turbobulk.WithProgress(nil))
	if err != nil {
		fmt.Printf("  %s Test data verification failed: %v\n", checkMark(false), err)
		return false
	}
	inserted := 0
	if result.Data != nil {
		inserted = result.Data.RowsInserted
	}
	if inserted != 3 {
		fmt.Printf("  %s Insert failed: expected 3 rows, got %d\n", checkMark(false), inserted)
		return false
	}
	fmt.Printf("  %s Inserted 3 test sites\n", checkMark(true))

	sites, err := c.RESTGet(ctx, "/api/dcim/sites/", url.Values{"name__startswith": {prefix}})
	if err != nil {
		fmt.Printf("  %s Test data verification failed: %v\n", checkMark(false), err)
		return false
	}
	siteIDs := extractIDs(sites)
	if len(siteIDs) != 3 {
		fmt.Printf("  %s Verification failed: expected 3 sites, found %d\n", checkMark(false), len(siteIDs))
		return false
	}

	deletePath := runner.TempPath("verify_test_sites_delete.jsonl.gz")
	if err := jsonlutil.CreatePK(siteIDs, deletePath, true); err != nil {
		fmt.Printf("  %s Test data verification failed: %v\n", checkMark(false), err)
		return false
	}
	defer os.Remove(deletePath)

	delResult, err := c.Delete(ctx, "dcim.site", deletePath, turbobulk.WithProgress(nil))
	if err != nil {
		fmt.Printf("  %s Test data verification failed: %v\n", checkMark(false), err)
		return false
	}
	deleted := 0
	if delResult.Data != nil {
		deleted = delResult.Data.RowsDeleted
	}
	if deleted != 3 {
		fmt.Printf("  %s Delete failed: expected 3 rows, got %d\n", checkMark(false), deleted)
		return false
	}
	fmt.Printf("  %s Deleted 3 test sites\n", checkMark(true))
	return true
}

// extractIDs reads the "id" field out of every row in a REST list response.
// JSON numbers decode as float64, so this goes through runner.IntField
// rather than an int type assertion.
func extractIDs(resp map[string]any) []int {
	results, _ := resp["results"].([]any)
	ids := make([]int, 0, len(results))
	for _, r := range results {
		row, ok := r.(map[string]any)
		if !ok {
			continue
		}
		if id, ok := runner.IntField(row, "id"); ok {
			ids = append(ids, id)
		}
	}
	return ids
}
