// Command run-all runs the examples in dependency order against one NetBox
// with a shared prefix, stops at the first failure, removes everything the
// run created and prints a summary. Run it from the examples directory:
//
//	cd examples && go run ./run-all --prefix ex$(date +%s) [--skip-large] [--with-branching]
//
// It is the examples' own smoke test, the Go counterpart of the Python
// run_all_examples.py.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"time"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

type step struct {
	name string
	args []string
}

type result struct {
	name     string
	status   string
	duration time.Duration
}

func main() {
	os.Exit(run())
}

// run returns the process exit code so deferred cleanup runs before exit.
func run() int {
	flags := exampleutil.Define(fmt.Sprintf("ex%d", time.Now().Unix()%100000))
	skipLarge := flag.Bool("skip-large", false, "skip the gpu-datacenter sequence")
	withBranching := flag.Bool("with-branching", false, "include the branching example (needs netbox-branching; merges a branch)")
	keep := flag.Bool("keep", false, "leave the created objects in place")
	timeout := flag.Duration("timeout", 10*time.Minute, "per-example timeout")
	flag.Parse()

	client, err := flags.Client("run-all")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()
	p := flags.Prefix

	steps := []step{
		{"verify", []string{"./verify", "--test-data", "--prefix", p + "-verify"}},
		{"hello", []string{"./hello", "--prefix", p + "-hello", "--count", "5"}},
		{"device-inventory", []string{"./device-inventory", "--prefix", p + "-inv", "--count", "20"}},
		{"export-transform", []string{"./export-transform", "--prefix", p + "-hello"}},
		{"interface-bulk", []string{"./interface-bulk", "--prefix", p + "-ifb", "--devices", "4", "--per-device", "4"}},
		{"cable-connections", []string{"./cable-connections", "--prefix", p + "-ifb", "--max-cables", "5"}},
		{"post-hooks", []string{"./post-hooks", "--prefix", p + "-hooks", "--count", "20"}},
		{"cached-exports", []string{"./cached-exports", "--model", "dcim.site"}},
		{"validation", []string{"./validation", "--prefix", p + "-val", "--commit"}},
		{"event-streams", []string{"./event-streams", "--prefix", p + "-evt"}},
		{"parquet-roundtrip", []string{"./parquet-roundtrip", "--prefix", p + "-pq", "--count", "200"}},
	}
	if !*skipLarge {
		for _, cmd := range []string{"setup", "devices", "push", "status", "teardown"} {
			steps = append(steps, step{"gpu-datacenter " + cmd, []string{"./gpu-datacenter", "--prefix", p + "-gdc", cmd}})
		}
	}
	if *withBranching {
		steps = append(steps, step{"branching", []string{"./branching", "--prefix", p + "-br", "--merge"}})
	}

	var results []result
	failed := false
	for _, s := range steps {
		fmt.Printf("\n%s\n== %s: go run %s\n%s\n", strings.Repeat("=", 70), s.name, strings.Join(s.args, " "), strings.Repeat("=", 70))
		start := time.Now()
		cctx, cancel := context.WithTimeout(ctx, *timeout)
		cmd := exec.CommandContext(cctx, "go", append([]string{"run"}, s.args...)...) //nolint:gosec // arguments are this program's own fixed example list
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		// Children inherit the environment; flags given to run-all take
		// precedence over it, and a token resolved from the environment stays there.
		cmd.Env = append(os.Environ(), "NETBOX_URL="+client.BaseURL())
		if flags.Token != "" {
			cmd.Env = append(cmd.Env, "NETBOX_TOKEN="+flags.Token)
		}
		err := cmd.Run()
		timedOut := errors.Is(cctx.Err(), context.DeadlineExceeded)
		cancel()
		r := result{name: s.name, status: "PASS", duration: time.Since(start)}
		if err != nil {
			r.status = "FAIL"
			if timedOut {
				r.status = "TIMEOUT"
			}
			failed = true
		}
		results = append(results, r)
		if failed {
			break
		}
	}

	if !*keep {
		fmt.Printf("\n== cleanup of %s-*\n", p)
		cleanup(ctx, client, p)
	}

	fmt.Printf("\n%-24s %-8s %s\n", "example", "result", "duration")
	passed := 0
	for _, r := range results {
		fmt.Printf("%-24s %-8s %s\n", r.name, r.status, r.duration.Round(time.Millisecond))
		if r.status == "PASS" {
			passed++
		}
	}
	fmt.Printf("\n%d/%d passed (%d not run)\n", passed, len(results), len(steps)-len(results))
	if failed {
		return 1
	}
	return 0
}

// cleanup removes every object under the prefix in FK order, through the
// REST API so it works even when the client under test is broken.
func cleanup(ctx context.Context, client *turbobulk.Client, prefix string) {
	type idRow struct {
		ID int `json:"id"`
	}
	for _, step := range []struct {
		endpoint string
		filter   url.Values
	}{
		{"/api/dcim/cables/", url.Values{"label__isw": {prefix + "-"}}},
		{"/api/dcim/devices/", url.Values{"name__isw": {prefix + "-"}}}, // interfaces go with their device
		{"/api/dcim/racks/", url.Values{"name__isw": {prefix + "-"}}},
		{"/api/dcim/locations/", url.Values{"name__isw": {prefix + "-"}}},
		{"/api/dcim/sites/", url.Values{"slug__isw": {prefix + "-"}}},
		{"/api/dcim/device-types/", url.Values{"slug__isw": {prefix + "-"}}},
		{"/api/dcim/device-roles/", url.Values{"slug__isw": {prefix + "-"}}},
		{"/api/dcim/manufacturers/", url.Values{"slug__isw": {prefix + "-"}}},
	} {
		step.filter.Set("brief", "1")
		ids, err := turbobulk.RESTList[idRow](ctx, client, step.endpoint, step.filter)
		if err != nil {
			fmt.Printf("  %-26s list failed: %v\n", step.endpoint, err)
			continue
		}
		if len(ids) == 0 {
			continue
		}
		for len(ids) > 0 {
			chunk := ids
			if len(chunk) > 500 {
				chunk = ids[:500]
			}
			ids = ids[len(chunk):]
			if err := client.RESTDelete(ctx, step.endpoint, chunk); err != nil {
				fmt.Printf("  %-26s delete failed: %v\n", step.endpoint, err)
				break
			}
		}
		fmt.Printf("  %-26s removed\n", step.endpoint)
	}
}
