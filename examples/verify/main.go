// Command verify checks that a NetBox instance has TurboBulk installed and
// that the token can use it.
//
//	go run ./verify                 # read-only checks
//	go run ./verify --test-data     # also insert and delete three sites
//
// Exit status is non-zero when any check fails, so it can gate a pipeline.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

type check struct {
	name string
	run  func(context.Context, *turbobulk.Client) (string, error)
}

func main() {
	os.Exit(run())
}

// run returns the process exit code so deferred cleanup runs before exit.
func run() int {
	flags := exampleutil.Define("tbverify")
	testData := flag.Bool("test-data", false, "insert and delete three sites to prove writes work")
	flag.Parse()

	client, err := flags.Client("verify")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()
	fmt.Printf("Target: %s\n\n", client.BaseURL())

	checks := []check{
		{"API reachable", func(ctx context.Context, c *turbobulk.Client) (string, error) {
			models, err := c.Models(ctx)
			if err != nil {
				return "", err
			}
			writable := 0
			for _, m := range models {
				if m.Writable() {
					writable++
				}
			}
			return fmt.Sprintf("%d models, %d writable", len(models), writable), nil
		}},
		{"Schema introspection", func(ctx context.Context, c *turbobulk.Client) (string, error) {
			s, err := c.ModelSchema(ctx, "dcim.site")
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("%d fields in dcim.site, JSONL format v%d", len(s.Fields), s.JSONLFormatVersion), nil
		}},
		{"Template generation", func(ctx context.Context, c *turbobulk.Client) (string, error) {
			t, err := c.Template(ctx, "dcim.site", false)
			if err != nil {
				return "", err
			}
			for _, f := range []string{"name", "slug", "status"} {
				if !t.Has(f) {
					return "", fmt.Errorf("template lacks %s", f)
				}
			}
			return fmt.Sprintf("%d fields", t.Len()), nil
		}},
		{"Dry-run validation (worker running)", func(ctx context.Context, c *turbobulk.Client) (string, error) {
			name := flags.Prefix + "-dryrun"
			result, err := c.Validate(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: rows(name, 1)})
			if err != nil {
				return "", err
			}
			if !result.Valid {
				return "", result.Err()
			}
			return fmt.Sprintf("%d row validated, job %s", result.Rows, result.Job.JobID), nil
		}},
	}
	if *testData {
		checks = append(checks, check{"Insert and delete test data", func(ctx context.Context, c *turbobulk.Client) (string, error) {
			name := flags.Prefix + "-testdata"
			job, err := c.Load(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: rows(name, 3), CreateChangelogs: turbobulk.Bool(false)})
			if err != nil {
				return "", err
			}
			if job.Data.RowsInserted != 3 {
				return "", fmt.Errorf("inserted %d rows, want 3", job.Data.RowsInserted)
			}
			type idRow struct {
				ID int `json:"id"`
			}
			ids, err := turbobulk.RESTList[idRow](ctx, c, "/api/dcim/sites/", url.Values{"slug__isw": {name}, "brief": {"1"}})
			if err != nil {
				return "", err
			}
			if len(ids) != 3 {
				return "", fmt.Errorf("REST API sees %d sites, want 3", len(ids))
			}
			path := filepath.Join(os.TempDir(), "verify-delete.jsonl")
			if err := turbobulk.WriteJSONL(path, ids); err != nil {
				return "", err
			}
			del, err := c.Delete(ctx, turbobulk.DeleteRequest{Model: "dcim.site", DataPath: path, CreateChangelogs: turbobulk.Bool(false)})
			if err != nil {
				return "", err
			}
			if del.Data.RowsDeleted != 3 {
				return "", fmt.Errorf("deleted %d rows, want 3", del.Data.RowsDeleted)
			}
			return "3 sites inserted and deleted", nil
		}})
	}

	passed := 0
	for _, ck := range checks {
		detail, err := ck.run(ctx, client)
		if err != nil {
			fmt.Printf("  ✗ %s: %v\n", ck.name, err)
			continue
		}
		passed++
		fmt.Printf("  ✓ %s (%s)\n", ck.name, detail)
	}
	fmt.Println()
	if passed != len(checks) {
		fmt.Printf("%d/%d checks passed\n", passed, len(checks))
		return 1
	}
	fmt.Printf("All %d checks passed. TurboBulk is ready to use.\n", len(checks))
	return 0
}

func rows(name string, n int) string {
	type site struct {
		Name   string `json:"name"`
		Slug   string `json:"slug"`
		Status string `json:"status"`
	}
	out := make([]site, 0, n)
	for i := 1; i <= n; i++ {
		out = append(out, site{fmt.Sprintf("%s-%d", name, i), fmt.Sprintf("%s-%d", name, i), "active"})
	}
	path := filepath.Join(os.TempDir(), "verify.jsonl")
	if err := turbobulk.WriteJSONL(path, out); err != nil {
		exampleutil.Exit(err)
	}
	return path
}
