// Example 09: TurboBulk Export Caching
//
// This example demonstrates how to use TurboBulk's export caching feature
// for efficient repeated exports.
//
// Key concepts:
//  1. Cache HIT: When data hasn't changed, get cached file instantly (HTTP 200)
//  2. Cache MISS: When data changed or first request, new job created (HTTP 202)
//  3. Force refresh: Bypass cache to get fresh data
//  4. Check-only mode: Verify cache status without creating jobs
//  5. Client-side caching: Avoid re-downloading unchanged files
//
// Use cases:
//   - Scheduled sync jobs that need to export data regularly
//   - Analytics pipelines where data changes infrequently
//   - Multi-system integrations with polling-based updates
//
// Usage:
//
//	go run ./09-cached-exports --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
//
// Prerequisites:
//   - Some devices must exist in NetBox
//
// This example takes --model in addition to --url and --token, which the
// shared runner.Flags does not carry, so — like examples 03 and 05 — it
// registers its own FlagSet rather than calling runner.Parse.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/runner"
)

func main() {
	fs := flag.NewFlagSet("cached-exports", flag.ExitOnError)
	nbURL := fs.String("url", "", "NetBox URL (or set NETBOX_URL)")
	token := fs.String("token", "", "API token (or set NETBOX_TOKEN)")
	model := fs.String("model", "dcim.device", "Model to export")
	// Parse cannot fail: ExitOnError terminates the process on a bad flag.
	_ = fs.Parse(os.Args[1:])

	c, err := runner.Client(runner.Flags{URL: *nbURL, Token: *token})
	if err != nil {
		runner.Fatal(err)
	}
	ctx := context.Background()
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	if err := run(ctx, c, *model); err != nil {
		runner.Fatal(err)
	}
}

// run walks through the five caching scenarios the example demonstrates, in
// the same order and with the same reporting as the Python original. Every
// call is quiet (turbobulk.WithProgress(nil)): the Python original made raw
// HTTP requests here rather than going through its client's verbose job
// polling, so nothing but the summarized cache/timing info below was ever
// printed for these calls.
func run(ctx context.Context, c *turbobulk.Client, model string) error {
	// ============================================================
	// Step 1: First export (cache miss - creates new job)
	// ============================================================
	fmt.Println()
	runner.Section(os.Stdout, "STEP 1: First Export (Cache Miss)")

	start := time.Now()
	result1, err := exportWithCacheInfo(ctx, c, model)
	if err != nil {
		return err
	}
	duration1 := time.Since(start)

	fmt.Printf("Result: %s\n", cacheLabel(result1.Cached))
	fmt.Printf("Duration: %.2fs\n", duration1.Seconds())
	if result1.CacheKey != "" {
		fmt.Printf("Cache key: %s...\n", truncate(result1.CacheKey, 32))
	}
	if result1.RowCount > 0 {
		fmt.Printf("Rows: %d\n", result1.RowCount)
	}

	// Store the cache key for later comparison.
	cacheKey := result1.CacheKey

	// ============================================================
	// Step 2: Second export (cache hit - instant response)
	// ============================================================
	fmt.Println()
	runner.Section(os.Stdout, "STEP 2: Second Export (Cache Hit Expected)")

	start = time.Now()
	result2, err := exportWithCacheInfo(ctx, c, model)
	if err != nil {
		return err
	}
	duration2 := time.Since(start)

	fmt.Printf("Result: %s\n", cacheLabel(result2.Cached))
	fmt.Printf("Duration: %.2fs\n", duration2.Seconds())

	if result2.Cached {
		fmt.Printf("Speed improvement: %.1fx faster!\n", speedup(duration1, duration2))
	} else {
		fmt.Println("Note: Cache miss may indicate data changed between requests")
	}

	// ============================================================
	// Step 3: Check cache status without creating job
	// ============================================================
	fmt.Println()
	runner.Section(os.Stdout, "STEP 3: Check Cache Status Only")

	status, err := c.CheckExportCache(ctx, model, turbobulk.WithProgress(nil))
	if err != nil {
		return err
	}
	fmt.Printf("Cache status: %s\n", validityLabel(status.Cached))
	if status.DataChanged {
		fmt.Println("Data has changed since last cache")
	}

	// ============================================================
	// Step 4: Use client_cache_key for 304 response
	// ============================================================
	if cacheKey != "" {
		fmt.Println()
		runner.Section(os.Stdout, "STEP 4: Client Cache Validation (304 Response)")

		// WithNoWait matches the Python original, which sent a single POST
		// here and never polled a job to completion — this step is about the
		// immediate response code, not about waiting out a fresh export.
		result304, err := c.Export(ctx, model,
			turbobulk.WithClientCacheKey(cacheKey),
			turbobulk.WithNoWait(),
			turbobulk.WithProgress(nil),
		)
		if err != nil {
			return err
		}

		switch {
		case result304.StatusCode == 304:
			fmt.Println("Server returned 304 Not Modified - client cache is current!")
			fmt.Println("No need to re-download the file.")
		case result304.Cached:
			fmt.Println("Cache valid but client has different version")
			fmt.Printf("New cache key: %s...\n", truncate(result304.CacheKey, 32))
		default:
			fmt.Println("Cache invalid - would need to create new job")
		}
	}

	// ============================================================
	// Step 5: Force refresh to bypass cache
	// ============================================================
	fmt.Println()
	runner.Section(os.Stdout, "STEP 5: Force Refresh (Bypass Cache)")

	// Unlike examples 05/06, where WithForceRefresh guards against a stale
	// export corrupting foreign keys, here it exists purely to show the
	// bypass in action. WithNoWait matches the Python original, which never
	// polled the resulting job to completion either.
	start = time.Now()
	resultFresh, err := c.Export(ctx, model,
		turbobulk.WithForceRefresh(),
		turbobulk.WithNoWait(),
		turbobulk.WithProgress(nil),
	)
	if err != nil {
		return err
	}
	durationFresh := time.Since(start)

	fmt.Printf("Result: %s\n", cacheLabel(resultFresh.Cached))
	fmt.Printf("Duration: %.2fs\n", durationFresh.Seconds())
	if resultFresh.JobID != "" {
		fmt.Printf("New job created: %s\n", resultFresh.JobID)
	}

	// ============================================================
	// Summary
	// ============================================================
	fmt.Println()
	runner.Section(os.Stdout, "SUMMARY")
	fmt.Printf("First export (cold):      %.2fs\n", duration1.Seconds())
	fmt.Printf("Second export (cached):   %.2fs\n", duration2.Seconds())
	fmt.Printf("Force refresh:            %.2fs\n", durationFresh.Seconds())

	if duration2 < duration1/2 {
		fmt.Printf("\nCaching provided %.1fx speedup!\n", speedup(duration1, duration2))
	}

	return nil
}

// exportWithCacheInfo exports model the standard way: a cache hit returns
// immediately, a cache miss creates a job and waits for it. WithPollTimeout
// matches the "Max 60 seconds" cap the Python original's hand-rolled polling
// loop used, rather than the client's one-hour default.
func exportWithCacheInfo(ctx context.Context, c *turbobulk.Client, model string) (*turbobulk.ExportResult, error) {
	return c.Export(ctx, model,
		turbobulk.WithOutputPath(runner.TempPath("cached_export.jsonl.gz")),
		turbobulk.WithPollTimeout(60*time.Second),
		turbobulk.WithProgress(nil),
	)
}

// cacheLabel reports whether an export result came from the cache, matching
// the Python original's "CACHED" / "NEW JOB" strings.
func cacheLabel(cached bool) string {
	if cached {
		return "CACHED"
	}
	return "NEW JOB"
}

// validityLabel reports whether a cache-status check found a usable cache,
// matching the Python original's "VALID" / "INVALID/MISSING" strings.
func validityLabel(cached bool) string {
	if cached {
		return "VALID"
	}
	return "INVALID/MISSING"
}

// truncate returns the first n bytes of s, or s unchanged if it is already no
// longer than n. Go panics on an out-of-range slice, unlike Python's
// forgiving s[:n] on a short string, so the length is checked first.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// speedup reports how many times faster warm was than cold, flooring warm at
// one millisecond the way the Python original's max(duration2, 0.001) did, so
// a near-instant cache hit does not divide by (near) zero.
func speedup(cold, warm time.Duration) float64 {
	return cold.Seconds() / max(warm.Seconds(), 0.001)
}
