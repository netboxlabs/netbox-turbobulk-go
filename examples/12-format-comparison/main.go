// Example 12: JSONL vs Parquet Format Comparison
//
// Demonstrates both data formats supported by TurboBulk:
//   - JSONL (JSON Lines): Row-oriented, easy to create, default format
//   - Parquet: Columnar, compact, high performance
//
// Shows how to:
//   - Create data in both formats
//   - Load using each format
//   - Compare file sizes and performance
//   - Choose the right format for your use case
//
// Usage:
//
//	go run ./12-format-comparison --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
//
// This example takes --count with a nonzero default, and a --skip-cleanup
// flag with no equivalent in the shared runner.Flags, so — like examples 06
// and 09 — it registers its own FlagSet rather than calling runner.Parse.
//
// This is one of only two examples that use Parquet (the other is 06): the
// whole point here is comparing it against JSONL, so both examples/internal/
// jsonlutil and examples/internal/parquetutil are used side by side, which is
// the deliberate exception to the JSONL-default convention the other
// examples follow.
package main

import (
	"context"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/jsonlutil"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/parquetutil"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/runner"
)

// shortPollInterval overrides Load's default 1s poll interval for this
// example's two timed loads. At the default --count of 1,000 rows, both the
// JSONL and the Parquet load complete well within a single 1s tick, so
// without this override "Load time" would just measure how long it took the
// poller to notice completion — quantized to whole seconds — rather than any
// real difference between the two formats, which is the entire comparison
// this example exists to produce. This has no Python equivalent: the
// original's hand-rolled polling loop had the same 1s-default flaw, and
// applying WithPollInterval here is a deliberate improvement over it, not a
// port of it.
const shortPollInterval = 100 * time.Millisecond

func main() {
	fs := flag.NewFlagSet("format-comparison", flag.ExitOnError)
	nbURL := fs.String("url", "", "NetBox URL (or set NETBOX_URL)")
	token := fs.String("token", "", "API token (or set NETBOX_TOKEN)")
	count := fs.Int("count", 1000, "Number of rows")
	prefix := fs.String("prefix", "fmt", "Data prefix")
	cleanupOnly := fs.Bool("cleanup", false, "Cleanup only")
	skipCleanup := fs.Bool("skip-cleanup", false, "Skip cleanup after test")
	// Parse cannot fail: ExitOnError terminates the process on a bad flag.
	_ = fs.Parse(os.Args[1:])

	c, err := runner.Client(runner.Flags{URL: *nbURL, Token: *token})
	if err != nil {
		runner.Fatal(err)
	}
	ctx := context.Background()
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	if *cleanupOnly {
		if err := cleanup(ctx, c, *prefix); err != nil {
			runner.Fatal(err)
		}
		return
	}
	if err := run(ctx, c, *count, *prefix, *skipCleanup); err != nil {
		runner.Fatal(err)
	}
}

// run generates the same row-oriented site data, writes and loads it as
// JSONL and then as Parquet, and reports file size and load time for each,
// matching the Python original's main().
func run(ctx context.Context, c *turbobulk.Client, count int, prefix string, skipCleanup bool) error {
	fmt.Println()
	fmt.Println(strings.Repeat("=", 70))
	fmt.Printf("FORMAT COMPARISON: JSONL vs Parquet (%s rows)\n", comma(int64(count)))
	fmt.Println(strings.Repeat("=", 70))
	fmt.Println()

	fmt.Println("Generating test data...")
	rows := generateSiteData(count, prefix)

	// -------------------------------------------------------------------
	// JSONL Format (Default)
	// -------------------------------------------------------------------
	fmt.Println()
	fmt.Println("--- JSONL Format (Default) ---")

	jsonlPath := runner.TempPath(prefix + "_sites.jsonl.gz")
	if err := jsonlutil.Create(rows, jsonlPath, true); err != nil {
		return err
	}
	jsonlSize, err := fileSize(jsonlPath)
	if err != nil {
		return err
	}
	fmt.Printf("File: %s\n", filepath.Base(jsonlPath))
	fmt.Printf("Size: %s bytes (%.1f KB)\n", comma(jsonlSize), float64(jsonlSize)/1024)

	fmt.Println("Loading JSONL data...")
	start := time.Now()
	// Progress printing is left at the default installed by runner.Client
	// rather than silenced with turbobulk.WithProgress(nil): the Python
	// original's client.load() defaults to verbose=True and neither call here
	// overrides it, so its timed region included the same progress output
	// this one does. That I/O is symmetric between the JSONL and Parquet
	// loads below, so it does not bias the comparison the numbers here are
	// making, even though it does mean "Load time" is not a pure measure of
	// server-side throughput.
	//
	// WithPollInterval(shortPollInterval) has no Python equivalent: the
	// default 1s poll interval quantizes a load that finishes in a fraction
	// of a second to "however many whole seconds it took to notice
	// completion," which for this example's whole-thousand-row default is
	// the entire point being measured. Applied identically to both the
	// JSONL and Parquet loads below, so the comparison stays symmetric.
	if _, err := c.Load(ctx, "dcim.site", jsonlPath, turbobulk.WithPollInterval(shortPollInterval)); err != nil {
		return err
	}
	jsonlDuration := time.Since(start)
	fmt.Printf("Load time: %.2fs (%s rows/sec)\n", jsonlDuration.Seconds(), commaFloat0(rowsPerSecond(count, jsonlDuration)))

	// Clean up the JSONL test data via export + delete before loading the
	// Parquet copy, so the two loads don't collide on the same slugs.
	fmt.Println("Cleaning up JSONL test data...")
	cleanupExport, err := c.Export(ctx, "dcim.site",
		turbobulk.WithFilters(map[string]any{"slug__startswith": prefix}),
		turbobulk.WithFields("id"),
		turbobulk.WithOutputPath(runner.TempPath(prefix+"_cleanup.jsonl.gz")),
		turbobulk.WithProgress(nil),
	)
	if err != nil {
		return err
	}
	if cleanupExport.Path != "" {
		if _, err := c.Delete(ctx, "dcim.site", cleanupExport.Path, turbobulk.WithProgress(nil)); err != nil {
			return err
		}
	}

	// -------------------------------------------------------------------
	// Parquet Format (High Performance)
	// -------------------------------------------------------------------
	fmt.Println()
	fmt.Println("--- Parquet Format (High Performance) ---")

	columns := map[string][]any{
		"name":        make([]any, len(rows)),
		"slug":        make([]any, len(rows)),
		"status":      make([]any, len(rows)),
		"description": make([]any, len(rows)),
	}
	for i, r := range rows {
		columns["name"][i] = r["name"]
		columns["slug"][i] = r["slug"]
		columns["status"][i] = r["status"]
		columns["description"][i] = r["description"]
	}

	parquetPath := runner.TempPath(prefix + "_sites.parquet")
	if err := parquetutil.Create(columns, parquetPath); err != nil {
		return err
	}
	parquetSize, err := fileSize(parquetPath)
	if err != nil {
		return err
	}
	fmt.Printf("File: %s\n", filepath.Base(parquetPath))
	fmt.Printf("Size: %s bytes (%.1f KB)\n", comma(parquetSize), float64(parquetSize)/1024)

	fmt.Println("Loading Parquet data...")
	start = time.Now()
	if _, err := c.Load(ctx, "dcim.site", parquetPath, turbobulk.WithPollInterval(shortPollInterval)); err != nil {
		return err
	}
	parquetDuration := time.Since(start)
	fmt.Printf("Load time: %.2fs (%s rows/sec)\n", parquetDuration.Seconds(), commaFloat0(rowsPerSecond(count, parquetDuration)))

	// -------------------------------------------------------------------
	// Comparison Summary
	// -------------------------------------------------------------------
	fmt.Println()
	fmt.Println(strings.Repeat("=", 70))
	fmt.Println("COMPARISON SUMMARY")
	fmt.Println(strings.Repeat("=", 70))
	fmt.Printf("%-25s %-20s %-20s\n", "Metric", "JSONL (gzip)", "Parquet")
	fmt.Println(strings.Repeat("-", 65))
	fmt.Printf("%-25s %s bytes%-8s %s bytes\n", "File size", comma(jsonlSize), "", comma(parquetSize))

	if parquetSize > 0 {
		ratio := float64(jsonlSize) / float64(parquetSize)
		smaller, ratioVal := "JSONL", 1/ratio
		if ratio > 1 {
			smaller, ratioVal = "Parquet", ratio
		}
		fmt.Printf("%-25s %s is %.1fx smaller\n", "Size comparison", smaller, ratioVal)
	}

	fmt.Printf("%-25s %.2fs%-14s %.2fs\n", "Load time", jsonlDuration.Seconds(), "", parquetDuration.Seconds())
	fmt.Printf("%-25s %s rows/sec%-6s %s rows/sec\n", "Throughput",
		commaFloat0(rowsPerSecond(count, jsonlDuration)), "", commaFloat0(rowsPerSecond(count, parquetDuration)))
	fmt.Println("Note: these timings include job-submission and polling overhead; read them as a relative JSONL-vs-Parquet comparison, not an absolute throughput benchmark.")

	fmt.Println()
	fmt.Printf("%-25s %-20s %-20s\n", "Feature comparison", "JSONL", "Parquet")
	fmt.Println(strings.Repeat("-", 65))
	// The Python original said "Requires PyArrow" and listed "Python, Java,
	// Go..."; both are retargeted here. This program just built its Parquet
	// file with parquet-go, so naming PyArrow would contradict the run the
	// reader is watching.
	fmt.Printf("%-25s %-20s %-20s\n", "Ease of creation", "Very easy", "Requires parquet-go")
	fmt.Printf("%-25s %-20s %-20s\n", "Language support", "Universal (JSON)", "Go, Java, Python...")
	fmt.Printf("%-25s %-20s %-20s\n", "Data orientation", "Row-oriented", "Column-oriented")
	fmt.Printf("%-25s %-20s %-20s\n", "Human readable", "Yes", "No")
	fmt.Printf("%-25s %-20s %-20s\n", "Compression", "gzip (automatic)", "Snappy (built-in)")
	fmt.Println(strings.Repeat("=", 70))

	// -------------------------------------------------------------------
	// Recommendation
	// -------------------------------------------------------------------
	fmt.Println()
	fmt.Println("RECOMMENDATION:")
	fmt.Println("  JSONL (Default): Easy integration, any language, moderate datasets")
	fmt.Println("  Parquet: Maximum performance, large/repeated operations, columnar tooling")
	fmt.Println()

	if !skipCleanup {
		return cleanup(ctx, c, prefix)
	}
	fmt.Println()
	fmt.Println("Skipping cleanup. Run with --cleanup to remove test data.")
	return nil
}

// generateSiteData builds count row dicts for prefix, matching the Python
// original's generate_site_data.
func generateSiteData(count int, prefix string) []map[string]any {
	rows := make([]map[string]any, 0, count)
	for i := 1; i <= count; i++ {
		rows = append(rows, map[string]any{
			"name":        fmt.Sprintf("%s-SITE-%05d", prefix, i),
			"slug":        fmt.Sprintf("%s-site-%05d", prefix, i),
			"status":      "active",
			"description": fmt.Sprintf("Test site %d for format comparison", i),
		})
	}
	return rows
}

// cleanup removes the sites this example created, via export-then-delete,
// matching the Python original's standalone cleanup function.
func cleanup(ctx context.Context, c *turbobulk.Client, prefix string) error {
	fmt.Printf("\nCleaning up %s-* sites...\n", prefix)

	exportResult, err := c.Export(ctx, "dcim.site",
		turbobulk.WithFilters(map[string]any{"slug__startswith": prefix}),
		turbobulk.WithFields("id"),
		turbobulk.WithOutputPath(runner.TempPath(prefix+"_cleanup.jsonl.gz")),
		turbobulk.WithProgress(nil),
	)
	if err != nil {
		return err
	}

	if exportResult.Path == "" {
		fmt.Println("No sites found to clean up")
		return nil
	}

	if _, err := c.Delete(ctx, "dcim.site", exportResult.Path, turbobulk.WithProgress(nil)); err != nil {
		return err
	}
	fmt.Println("Cleanup complete")
	return nil
}

// rowsPerSecond computes count/d the way the Python original's
// `args.count / duration if duration > 0 else 0` did.
func rowsPerSecond(count int, d time.Duration) float64 {
	if d.Seconds() <= 0 {
		return 0
	}
	return float64(count) / d.Seconds()
}

// fileSize returns the size in bytes of the file at path.
func fileSize(path string) (int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

// commaFloat0 formats f rounded to the nearest integer with thousands
// separators, matching Python's f"{f:,.0f}" format spec.
func commaFloat0(f float64) string {
	return comma(int64(math.Round(f)))
}

// comma formats n with thousands separators, e.g. 34816 -> "34,816",
// matching Python's f"{n:,}" format spec used throughout the source. This
// duplicates example 06's own private comma helper (there over int), which is
// not exported.
func comma(n int64) string {
	neg := n < 0
	if neg {
		n = -n
	}
	s := strconv.FormatInt(n, 10)

	var parts []string
	for len(s) > 3 {
		parts = append([]string{s[len(s)-3:]}, parts...)
		s = s[:len(s)-3]
	}
	parts = append([]string{s}, parts...)

	result := strings.Join(parts, ",")
	if neg {
		result = "-" + result
	}
	return result
}
