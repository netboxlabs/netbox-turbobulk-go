// Command export-transform is an ETL round trip: export sites matching a
// prefix, change them locally, and upsert the result back.
//
//	go run ./export-transform --prefix hello
//
// Run ./hello first to have something to transform. Exported JSONL uses the
// same column names a load expects, so rows can be edited and sent straight
// back; only the primary key is needed to target the existing rows.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

type site struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	Slug        string `json:"slug"`
	Status      string `json:"status"`
	Description string `json:"description"`
}

func main() {
	flags := exampleutil.Define("hello")
	status := flag.String("status", "planned", "new status for the matching sites")
	flag.Parse()

	// An empty prefix would match every site in the instance and rewrite all
	// of them; refuse rather than guess.
	if strings.TrimSpace(flags.Prefix) == "" {
		exampleutil.Exit(fmt.Errorf("--prefix is required: it selects the sites to transform"))
	}
	client, err := flags.Client("export-transform")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	exampleutil.Section("Export")
	// Filters are Django ORM lookups on the model. Fields trims the export to
	// what the transform needs, which also makes the file smaller.
	export, err := client.Export(ctx, turbobulk.ExportRequest{
		Model:      "dcim.site",
		Filters:    map[string]any{"name__startswith": flags.Prefix},
		Fields:     []string{"id", "name", "slug", "status", "description"},
		OutputPath: filepath.Join(os.TempDir(), "sites-export.jsonl.gz"),
		Progress:   turbobulk.LogProgress(os.Stdout),
	})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("%d rows -> %s (cached: %v)\n", export.RowCount, export.Path, export.Cached)
	if export.RowCount == 0 {
		fmt.Println("nothing to transform; run ./hello first")
		return
	}

	exampleutil.Section("Transform")
	rows, err := turbobulk.ReadJSONL[site](export.Path)
	if err != nil {
		exampleutil.Exit(err)
	}
	for i := range rows {
		rows[i].Status = *status
		rows[i].Description = strings.TrimSpace(rows[i].Description + " [transformed]")
	}
	path := filepath.Join(os.TempDir(), "sites-transformed.jsonl.gz")
	if err := turbobulk.WriteJSONL(path, rows); err != nil {
		exampleutil.Exit(err)
	}

	exampleutil.Section("Validate, then upsert")
	// A dry run costs one job and catches problems before anything is written.
	check, err := client.Validate(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: path, Mode: turbobulk.ModeUpsert, ConflictFields: []string{"id"}})
	if err != nil {
		exampleutil.Exit(err)
	}
	if err := check.Err(); err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("dry run: %d rows valid\n", check.Rows)

	job, err := client.Load(ctx, turbobulk.LoadRequest{
		Model: "dcim.site", DataPath: path, Mode: turbobulk.ModeUpsert, ConflictFields: []string{"id"},
		Progress: turbobulk.LogProgress(os.Stdout),
	})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("\n%d sites updated in %s\n", job.Data.RowsUpdated, job.Duration().Round(1e6))
}
