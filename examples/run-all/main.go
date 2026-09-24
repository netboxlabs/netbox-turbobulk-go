// Run-all: TurboBulk Example Runner
//
// Runs the twelve numbered examples in sequence against a live NetBox,
// reporting a pass/fail summary and exiting non-zero if any example failed —
// a smoke test for the whole examples suite, complementing verify's smoke
// test of the TurboBulk installation itself.
//
// Usage:
//
//	NETBOX_TOKEN=YOUR_TOKEN go run ./run-all --url https://your-instance.cloud.netboxapp.com
//
// Or set NETBOX_URL too and run without flags. --token also works, but it
// leaves the token in this process's argv, where ps shows it to any local
// user. Either way, the token reaches each example through its NETBOX_TOKEN
// environment variable, never its command line. Must be run from
// the examples/ directory: it invokes sibling examples as "go run ./NN-name"
// relative to the current directory, the same way a person would run them by
// hand.
//
//	go run ./run-all --skip 08          # exclude examples whose directory name contains "08"
//	go run ./run-all --only 01,02,03    # run only these
//
// --skip and --only each take a comma-separated list of substrings, matched
// against example directory names — the same substring matching the Python
// original used, translated from repeatable --skip/--only arguments
// (argparse nargs='*') to a single comma-separated flag apiece, since the
// standard flag package has no repeatable-flag equivalent.
//
// # Environment-dependent examples
//
// Two examples cannot be expected to succeed in every environment:
//
//   - 08-branching-workflow requires the netbox-branching plugin. The
//     example itself checks for it and exits non-zero with a clear message
//     when it is missing (see 08-branching-workflow/main.go). The Python
//     original made no accommodation for this: it ran 08 unconditionally and
//     let it fail, which meant run_all_examples.py could not exit 0 against
//     any NetBox lacking the plugin. This port keeps 08 in the default run,
//     for the same reason the Python original did — a healthy environment
//     with the plugin installed gets full coverage — but gives the operator
//     an escape hatch that Python's script also had (--skip) to exclude it:
//     "go run ./run-all --skip 08-branching-workflow".
//
//   - 06-gpu-datacenter-cabling's own default topology (8 pods) creates
//     roughly 35,000 cables, and scaling it up is the example's whole point.
//     That is far too many objects for a smoke test to create in a shared or
//     freshly seeded NetBox instance. This port always runs 06 with a tiny
//     explicit topology (1 pod, 2 leaves, 2 GPU servers per leaf, 2 NICs per
//     GPU server — a few dozen cables), regardless of --skip/--only, mirroring
//     the same scale-down the Python original applied to its own setup/
//     devices/status/teardown steps. Unlike the Python original, this port's
//     06 sequence also runs "push" — the operation that actually creates
//     cables — so it exercises the behavior the example exists to
//     demonstrate; the Python original's sequence never called it.
//
// # Cleanup ordering
//
// Examples 04 and 05 operate on devices example 02 creates, so cleaning up
// 02 immediately after it runs — before 04 and 05 have had a chance to use
// its devices — would break them. Every example's cleanup (the --cleanup
// flag examples 01, 02, 07, 08, 10, and 11 carry, or "teardown" for 06) is
// therefore deferred to a final pass run after every example has attempted
// to run, in reverse order, matching the Python original's own single
// "Final cleanup" pass at the end rather than its per-example pre/post
// cleanup_by_prefix calls — which this port does not reproduce, both because
// they duplicate what each example's own --cleanup flag now does and because
// the Python original's default of running post-cleanup after every example
// unless explicitly skipped would, if followed literally, delete example
// 02's devices immediately after example 02 runs, before 04 and 05 get to
// use them.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/jsonlutil"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/runner"
)

// examples lists the example directories to run, in numeric order, spelled
// out explicitly rather than discovered by globbing "[0-9]*-*": a renamed or
// added directory should make this list visibly wrong and fail loudly, not
// silently be skipped or silently picked up.
var examples = []string{
	"01-hello-turbobulk",
	"02-device-inventory",
	"03-export-transform",
	"04-interface-bulk",
	"05-cable-connections",
	"06-gpu-datacenter-cabling",
	"07-post-hooks",
	"08-branching-workflow",
	"09-cached-exports",
	"10-validation-best-practices",
	"11-event-streams",
	"12-format-comparison",
}

// runTimeout caps a single "go run ./NN-name ..." invocation. It is longer
// than the Python original's 120s subprocess.run timeout: a Go invocation
// may need to compile the example package before it can even start, on top
// of whatever the example itself does against the server.
const runTimeout = 180 * time.Second

func main() {
	fs := flag.NewFlagSet("run-all", flag.ExitOnError)
	nbURL := fs.String("url", "", "NetBox URL (or set NETBOX_URL)")
	token := fs.String("token", "", "API token (or set NETBOX_TOKEN)")
	prefix := fs.String("prefix", "", "Base prefix for created objects (default: a generated ex##### prefix)")
	skip := fs.String("skip", "", "Comma-separated substrings of example directory names to skip (e.g. \"06,08\")")
	only := fs.String("only", "", "Comma-separated substrings of example directory names to run exclusively")
	// Parse cannot fail: ExitOnError terminates the process on a bad flag.
	_ = fs.Parse(os.Args[1:])

	c, err := turbobulk.New(clientOpts(*nbURL, *token)...)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	ctx := context.Background()
	if err := ensurePrerequisites(ctx, c); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	base := *prefix
	if base == "" {
		base = fmt.Sprintf("ex%05d", time.Now().Unix()%100000)
	}
	fmt.Printf("\nUsing base prefix: %s\n", base)

	selected := filterExamples(examples, splitList(*only), splitList(*skip))
	if len(selected) == 0 {
		fmt.Println("No examples to run!")
		os.Exit(1)
	}
	fmt.Printf("\nRunning %d example(s)...\n", len(selected))

	baseArgs := commonArgs(*nbURL)
	env := envWithToken(*token)

	var results []exampleResult
	var cleanups []func()

	for _, dir := range selected {
		var res exampleResult
		var cleanup func()

		if dir == "06-gpu-datacenter-cabling" {
			res, cleanup = runGPUDatacenter(dir, base, baseArgs, env)
		} else {
			mainArgs, cleanupArgs := exampleArgs(dir, base)
			res = runOne(dir, dir, append(append([]string{}, baseArgs...), mainArgs...), env)
			if cleanupArgs != nil {
				cargs := append(append([]string{}, baseArgs...), cleanupArgs...)
				cleanup = func() { runOne(dir+" cleanup", dir, cargs, env) }
			}
		}

		results = append(results, res)
		if cleanup != nil {
			cleanups = append(cleanups, cleanup)
		}
	}

	success := printSummary(results)

	fmt.Println("\nFinal cleanup...")
	for i := len(cleanups) - 1; i >= 0; i-- {
		cleanups[i]()
	}

	if success {
		os.Exit(0)
	}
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

// commonArgs builds the --url argument passed to every example invocation,
// omitting it when empty so the subprocess falls back to its own inherited
// NETBOX_URL. The token is deliberately not passed as --token: runOne prints
// every command line, and a subprocess's argv is readable by any local user
// through ps. envWithToken carries it instead.
func commonArgs(nbURL string) []string {
	if nbURL == "" {
		return nil
	}
	return []string{"--url", nbURL}
}

// envWithToken returns the environment for every example invocation: this
// process's own environment with NETBOX_TOKEN set to token, which each
// example's turbobulk.New reads when it gets no --token flag. It returns nil
// when token is empty, so exec.Cmd inherits the environment unchanged —
// including any NETBOX_TOKEN already set. When NETBOX_TOKEN is already set,
// the appended entry still wins: exec.Cmd uses the last value of a
// duplicated key.
func envWithToken(token string) []string {
	if token == "" {
		return nil
	}
	return append(os.Environ(), "NETBOX_TOKEN="+token)
}

// exampleArgs returns the arguments for an example's main invocation and, if
// it supports one, its cleanup invocation. cleanup is nil for examples with
// no --cleanup equivalent: 03 only transforms sites 01 already created (and
// leaves nothing new to remove), 04 and 05 add interfaces and cables to
// devices example 02 owns (removed transitively when 02's cleanup deletes
// those devices), 09 only reads data, and 12 already cleans up after itself
// by default.
//
// 06-gpu-datacenter-cabling is not covered here: it needs several ordered
// subcommand invocations per run, not one, so runGPUDatacenter handles it
// separately.
func exampleArgs(dir, prefix string) (main []string, cleanup []string) {
	switch dir {
	case "01-hello-turbobulk":
		p := prefix + "-01"
		return []string{"--prefix", p, "--count", "5"}, []string{"--prefix", p, "--cleanup"}
	case "02-device-inventory":
		p := prefix + "-02"
		return []string{"--prefix", p, "--count", "20"}, []string{"--prefix", p, "--cleanup"}
	case "03-export-transform":
		return []string{"--filter-prefix", prefix + "-01"}, nil
	case "04-interface-bulk":
		return []string{"--device-prefix", prefix + "-02", "--device-limit", "5", "--interfaces-per-device", "4"}, nil
	case "05-cable-connections":
		return []string{"--device-prefix", prefix + "-02", "--max-cables", "5"}, nil
	case "07-post-hooks":
		p := prefix + "-hooks"
		return []string{"--prefix", p}, []string{"--prefix", p, "--cleanup"}
	case "08-branching-workflow":
		// No --prefix flag: 08 names everything it creates with its own
		// fixed "tb-branch" prefix (see 08-branching-workflow/main.go).
		return nil, []string{"--cleanup"}
	case "09-cached-exports":
		// Overridden to dcim.site rather than the default dcim.device:
		// ensurePrerequisites guarantees a site exists, not a device.
		return []string{"--model", "dcim.site"}, nil
	case "10-validation-best-practices":
		p := prefix + "-val"
		return []string{"--prefix", p}, []string{"--prefix", p, "--cleanup"}
	case "11-event-streams":
		p := prefix + "-evt"
		return []string{"--prefix", p}, []string{"--prefix", p, "--cleanup"}
	case "12-format-comparison":
		return []string{"--prefix", prefix + "-fmt", "--count", "100"}, nil
	default:
		return nil, nil
	}
}

// gpuDatacenterTopology returns the tiny topology flags every 06 invocation
// uses: 1 pod, 2 leaves per pod, 2 GPU servers per leaf, 2 NICs per GPU
// server — a few dozen cables rather than the ~35,000 the command's own
// defaults (8 pods) would create. See the package doc comment's
// "Environment-dependent examples" section for why this is fixed regardless
// of any flag this program exposes.
func gpuDatacenterTopology(prefix string) []string {
	return []string{
		"--prefix", prefix + "-gpu",
		"--pods", "1",
		"--leaves-per-pod", "2",
		"--gpu-servers-per-leaf", "2",
		"--nics-per-gpu-server", "2",
	}
}

// runGPUDatacenter runs example 06's setup/devices/push/status sequence and
// returns one aggregate result plus a cleanup closure that runs "teardown".
// The command word must come first in each invocation's argument list: 06's
// flag parsing (see 06-gpu-datacenter-cabling/main.go) only recognizes a
// command placed before its flags reliably, since the standard flag package
// stops parsing at the first argument that isn't a recognized flag.
func runGPUDatacenter(dir, prefix string, baseArgs, env []string) (exampleResult, func()) {
	topology := gpuDatacenterTopology(prefix)
	steps := []string{"setup", "devices", "push", "status"}

	var total time.Duration
	allPassed := true
	for _, step := range steps {
		args := commandArgs(step, baseArgs, topology)
		r := runOne(dir+" "+step, dir, args, env)
		total += r.duration
		if r.status != "PASS" {
			allPassed = false
		}
	}

	status := "PASS"
	if !allPassed {
		status = "FAIL"
	}

	cleanup := func() {
		runOne(dir+" teardown", dir, commandArgs("teardown", baseArgs, topology), env)
	}
	return exampleResult{name: dir, status: status, duration: total}, cleanup
}

// commandArgs assembles a 06-gpu-datacenter-cabling invocation's arguments
// with command first, as runGPUDatacenter's doc comment explains.
func commandArgs(command string, baseArgs, topology []string) []string {
	args := make([]string, 0, 1+len(baseArgs)+len(topology))
	args = append(args, command)
	args = append(args, baseArgs...)
	args = append(args, topology...)
	return args
}

// exampleResult is one example's (or, for 06, one aggregate) outcome.
type exampleResult struct {
	name     string
	status   string // PASS, FAIL, or TIMEOUT
	duration time.Duration
}

// runOne runs "go run ./dir args..." as a subprocess with environment env
// (nil inherits this process's environment), printing the same
// banner, command line, and combined output the Python original printed for
// each example, then returns the outcome.
//
// The Python original printed the subprocess's stdout and stderr streams
// separately (stdout to this program's stdout, stderr to this program's
// stderr). This merges both into a single interleaved stream instead, via
// CombinedOutput: simpler, and the ordering of a demo program's own output
// was never meaningful here.
func runOne(name, dir string, args, env []string) exampleResult {
	fmt.Printf("\n%s\n", strings.Repeat("=", 60))
	fmt.Printf("EXAMPLE: %s\n", name)
	fmt.Println(strings.Repeat("=", 60))
	fmt.Printf("\n  Running: go run ./%s %s\n", dir, strings.Join(args, " "))
	fmt.Println(strings.Repeat("-", 40))

	ctx, cancel := context.WithTimeout(context.Background(), runTimeout)
	defer cancel()

	start := time.Now()
	cmd := exec.CommandContext(ctx, "go", append([]string{"run", "./" + dir}, args...)...)
	cmd.Env = env
	out, runErr := cmd.CombinedOutput()
	duration := time.Since(start)

	fmt.Print(string(out))

	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		fmt.Printf("\n  Result: TIMEOUT (>%s)\n", runTimeout)
		return exampleResult{name: name, status: "TIMEOUT", duration: runTimeout}
	case runErr != nil:
		fmt.Printf("\n  Result: FAIL (%.1fs)\n", duration.Seconds())
		return exampleResult{name: name, status: "FAIL", duration: duration}
	default:
		fmt.Printf("\n  Result: PASS (%.1fs)\n", duration.Seconds())
		return exampleResult{name: name, status: "PASS", duration: duration}
	}
}

// printSummary prints the pass/fail line for every result, in the order they
// ran (a slice, not a map, precisely so this needs no sorting to be
// deterministic), and reports whether every example passed.
func printSummary(results []exampleResult) bool {
	fmt.Printf("\n%s\n", strings.Repeat("=", 60))
	fmt.Println("SUMMARY")
	fmt.Println(strings.Repeat("=", 60))

	passed := 0
	for _, r := range results {
		icon := "✗"
		if r.status == "PASS" {
			icon = "✓"
			passed++
		}
		fmt.Printf("  %s %s: %s (%.1fs)\n", icon, r.name, r.status, r.duration.Seconds())
	}
	fmt.Printf("\n  Total: %d/%d passed\n", passed, len(results))
	return passed == len(results)
}

// splitList parses a comma-separated --skip/--only value into its non-empty,
// trimmed components. An empty string yields a nil slice.
func splitList(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// filterExamples applies --only (keep only directories matching one of its
// substrings) and then --skip (drop directories matching one of its
// substrings) to all, matching the Python original's order of operations.
func filterExamples(all, only, skip []string) []string {
	selected := all
	if len(only) > 0 {
		var kept []string
		for _, dir := range selected {
			if containsAny(dir, only) {
				kept = append(kept, dir)
			}
		}
		selected = kept
	}
	if len(skip) > 0 {
		var kept []string
		for _, dir := range selected {
			if !containsAny(dir, skip) {
				kept = append(kept, dir)
			}
		}
		selected = kept
	}
	return selected
}

// containsAny reports whether s contains any of subs as a substring.
func containsAny(s string, subs []string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

// ensurePrerequisites creates the baseline objects — a manufacturer, device
// type, device role, and site — that the numbered examples assume already
// exist, the same check-then-create pass the Python original ran before its
// own example loop. A freshly provisioned NetBox has none of these; without
// them, example 02 and everything downstream of it would fail immediately on
// a missing device type or role rather than demonstrating anything.
func ensurePrerequisites(ctx context.Context, c *turbobulk.Client) error {
	fmt.Println("Checking and creating prerequisites...")

	mfrs, err := c.RESTGet(ctx, "/api/dcim/manufacturers/", url.Values{"limit": {"1"}})
	if err != nil {
		return err
	}
	if resultsOf(mfrs) == 0 {
		fmt.Println("  Creating manufacturer...")
		rows := []map[string]any{{"name": "Generic Corp", "slug": "generic-corp"}}
		if err := loadPrereq(ctx, c, "dcim.manufacturer", "prereq_mfr.jsonl.gz", rows); err != nil {
			return err
		}
		fmt.Println("    Created: Generic Corp")
	} else {
		fmt.Printf("  Manufacturers: OK (%s)\n", countOf(mfrs))
	}

	dts, err := c.RESTGet(ctx, "/api/dcim/device-types/", url.Values{"limit": {"1"}})
	if err != nil {
		return err
	}
	if resultsOf(dts) == 0 {
		fmt.Println("  Creating device type...")
		mfrID := 1
		if mfrs, err := c.RESTGet(ctx, "/api/dcim/manufacturers/", url.Values{"limit": {"1"}}); err == nil {
			if id, ok := firstResultID(mfrs); ok {
				mfrID = id
			}
		}
		rows := []map[string]any{{
			"manufacturer_id": mfrID,
			"model":           "Generic Server",
			"slug":            "generic-server",
			"u_height":        1,
		}}
		if err := loadPrereq(ctx, c, "dcim.devicetype", "prereq_dt.jsonl.gz", rows); err != nil {
			return err
		}
		fmt.Println("    Created: Generic Server")
	} else {
		fmt.Printf("  Device types: OK (%s)\n", countOf(dts))
	}

	roles, err := c.RESTGet(ctx, "/api/dcim/device-roles/", url.Values{"limit": {"1"}})
	if err != nil {
		return err
	}
	if resultsOf(roles) == 0 {
		fmt.Println("  Creating device role...")
		rows := []map[string]any{{"name": "Server", "slug": "server", "color": "ff0000"}}
		if err := loadPrereq(ctx, c, "dcim.devicerole", "prereq_role.jsonl.gz", rows); err != nil {
			return err
		}
		fmt.Println("    Created: Server")
	} else {
		fmt.Printf("  Device roles: OK (%s)\n", countOf(roles))
	}

	sites, err := c.RESTGet(ctx, "/api/dcim/sites/", url.Values{"limit": {"1"}})
	if err != nil {
		return err
	}
	if resultsOf(sites) == 0 {
		fmt.Println("  Creating site...")
		rows := []map[string]any{{"name": "Main DC", "slug": "main-dc", "status": "active"}}
		if err := loadPrereq(ctx, c, "dcim.site", "prereq_site.jsonl.gz", rows); err != nil {
			return err
		}
		fmt.Println("    Created: Main DC")
	} else {
		fmt.Printf("  Sites: OK (%s)\n", countOf(sites))
	}

	return nil
}

// loadPrereq writes rows to a temp JSONL file and loads it, quietly (no
// per-job progress output — these prerequisite checks print their own
// one-line summaries instead).
func loadPrereq(ctx context.Context, c *turbobulk.Client, model, tmpName string, rows []map[string]any) error {
	path := runner.TempPath(tmpName)
	if err := jsonlutil.Create(rows, path, true); err != nil {
		return err
	}
	defer os.Remove(path)
	_, err := c.Load(ctx, model, path, turbobulk.WithProgress(nil))
	return err
}

// resultsOf reports how many rows a REST list response's "results" array
// carries.
func resultsOf(resp map[string]any) int {
	results, _ := resp["results"].([]any)
	return len(results)
}

// countOf formats a REST list response's "count" field, falling back to "1"
// when the field is absent — matching the Python original's
// dict.get('count', 1), which only applied that default when the key was
// missing entirely, not when it was legitimately zero.
func countOf(resp map[string]any) string {
	if count, ok := runner.IntField(resp, "count"); ok {
		return strconv.Itoa(count)
	}
	return "1"
}

// firstResultID reads the "id" field of the first row in a REST list
// response. JSON numbers decode as float64, so this goes through
// runner.IntField rather than an int type assertion.
func firstResultID(resp map[string]any) (int, bool) {
	results, _ := resp["results"].([]any)
	if len(results) == 0 {
		return 0, false
	}
	row, ok := results[0].(map[string]any)
	if !ok {
		return 0, false
	}
	return runner.IntField(row, "id")
}
