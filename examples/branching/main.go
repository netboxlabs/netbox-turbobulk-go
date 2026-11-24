// Command branching loads into a netbox-branching branch, shows that main is
// untouched, exports from the branch, and optionally merges.
//
//	go run ./branching --prefix br            # create branch, load, export, leave it
//	go run ./branching --prefix br --merge    # ...and merge it into main
//
// Branch lifecycle calls go through the branching plugin's own REST API with
// the client's REST helpers; TurboBulk operations take the branch by name.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

type branch struct {
	ID       int    `json:"id"`
	Name     string `json:"name"`
	SchemaID string `json:"schema_id"`
	Status   struct {
		Value string `json:"value"`
	} `json:"status"`
}

func main() {
	flags := exampleutil.Define("br")
	merge := flag.Bool("merge", false, "merge the branch when done")
	flag.Parse()

	client, err := flags.Client("branching")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	exampleutil.Section("Create and provision a branch")
	name := fmt.Sprintf("%s-%d", flags.Prefix, time.Now().Unix())
	var br branch
	if err := client.RESTPost(ctx, "/api/plugins/branching/branches/", map[string]any{"name": name, "description": "TurboBulk Go example"}, &br); err != nil {
		exampleutil.Exit(fmt.Errorf("creating branch (is netbox-branching installed?): %w", err))
	}
	for br.Status.Value != "ready" {
		if br.Status.Value == "failed" {
			exampleutil.Exit(fmt.Errorf("branch %s failed to provision", name))
		}
		time.Sleep(2 * time.Second)
		if err := client.RESTGet(ctx, fmt.Sprintf("/api/plugins/branching/branches/%d/", br.ID), nil, &br); err != nil {
			exampleutil.Exit(err)
		}
	}
	fmt.Printf("branch %s ready (schema %s)\n", br.Name, br.SchemaID)

	exampleutil.Section("Load into the branch")
	rows := make([]map[string]any, 0, 20)
	for i := 1; i <= 20; i++ {
		n := fmt.Sprintf("%s-%02d", name, i)
		rows = append(rows, map[string]any{"name": n, "slug": n, "status": "planned"})
	}
	path := filepath.Join(os.TempDir(), "branch-sites.jsonl.gz")
	if err := turbobulk.WriteJSONL(path, rows); err != nil {
		exampleutil.Exit(err)
	}
	job, err := client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: path, Branch: br.Name, Progress: turbobulk.LogProgress(os.Stdout)})
	if err != nil {
		exampleutil.Exit(err)
	}
	// Event dispatch is deferred until merge for branch loads; the job says so.
	fmt.Printf("%d rows in branch %s; events: %s\n", job.Data.RowsInserted, job.Data.Branch, job.Data.EventDispatchNote)

	exampleutil.Section("Main is untouched, the branch is not")
	fmt.Printf("main:   %d sites named %s*\n", count(ctx, client, name), name)
	export, err := client.Export(ctx, turbobulk.ExportRequest{Model: "dcim.site", Filters: map[string]any{"name__startswith": name}, Branch: br.Name, Fields: []string{"id", "name", "status"}})
	if err != nil {
		exampleutil.Exit(err)
	}
	defer func() { _ = os.Remove(export.Path) }()
	fmt.Printf("branch: %d sites exported from the branch -> %s\n", export.RowCount, export.Path)

	if !*merge {
		fmt.Printf("\nBranch left in place. Review it at %s/plugins/branching/branches/%d/ or re-run with --merge.\n", client.BaseURL(), br.ID)
		return
	}

	exampleutil.Section("Merge")
	if err := client.RESTPost(ctx, fmt.Sprintf("/api/plugins/branching/branches/%d/merge/", br.ID), map[string]any{"commit": true}, nil); err != nil {
		exampleutil.Exit(err)
	}
	for br.Status.Value != "merged" {
		time.Sleep(2 * time.Second)
		if err := client.RESTGet(ctx, fmt.Sprintf("/api/plugins/branching/branches/%d/", br.ID), nil, &br); err != nil {
			exampleutil.Exit(err)
		}
		if br.Status.Value == "failed" {
			exampleutil.Exit(fmt.Errorf("merge failed"))
		}
	}
	fmt.Printf("merged; main now has %d sites named %s*\n", count(ctx, client, name), name)
}

func count(ctx context.Context, client *turbobulk.Client, prefix string) int {
	var page struct {
		Count int `json:"count"`
	}
	if err := client.RESTGet(ctx, "/api/dcim/sites/", url.Values{"limit": {"1"}, "name__isw": {prefix}}, &page); err != nil {
		exampleutil.Exit(err)
	}
	return page.Count
}
