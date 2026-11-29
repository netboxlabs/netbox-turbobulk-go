// Command parquet-roundtrip exchanges Parquet instead of JSONL with TurboBulk
// using the optional parquet module: it writes a Parquet load file, loads it,
// exports the same rows back as Parquet and reads them.
//
//	go run ./parquet-roundtrip --prefix pq --count 5000
//
// Parquet is worth it for very large loads (smaller files, typed columns) and
// for exports that feed analytics tooling. JSONL stays the simpler default.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
	"github.com/netboxlabs/netbox-turbobulk-go/parquet"
)

// Parquet column names must match the TurboBulk schema exactly. Lists (tags)
// need the "list" tag; nullable columns need "optional".
type siteIn struct {
	Name        string   `parquet:"name"`
	Slug        string   `parquet:"slug"`
	Status      string   `parquet:"status"`
	Description string   `parquet:"description"`
	Tags        []string `parquet:"_tags,list"`
}

type siteOut struct {
	ID     int64  `parquet:"id"`
	Name   string `parquet:"name"`
	Status string `parquet:"status"`
}

func main() {
	flags := exampleutil.Define("pq")
	count := flag.Int("count", 5000, "sites to load")
	flag.Parse()

	client, err := flags.Client("parquet-roundtrip")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	exampleutil.Section("Write Parquet")
	in := filepath.Join(os.TempDir(), "sites.parquet")
	w, err := parquet.Create[siteIn](in, parquet.WithCompression(parquet.Zstd()))
	if err != nil {
		exampleutil.Exit(err)
	}
	for i := 1; i <= *count; i++ {
		name := fmt.Sprintf("%s-%05d", flags.Prefix, i)
		if err := w.Write(siteIn{Name: name, Slug: name, Status: "active", Description: "parquet example"}); err != nil {
			exampleutil.Exit(err)
		}
	}
	if err := w.Close(); err != nil {
		exampleutil.Exit(err)
	}
	info, _ := os.Stat(in)
	fmt.Printf("%d rows, %d bytes\n", w.Rows(), info.Size())

	exampleutil.Section("Load")
	job, err := client.Load(ctx, turbobulk.LoadRequest{
		Model: "dcim.site", DataPath: in, Format: turbobulk.FormatParquet,
		Mode: turbobulk.ModeUpsert, ConflictFields: []string{"slug"},
		CreateChangelogs: turbobulk.Bool(false),
		Progress:         turbobulk.LogProgress(os.Stdout),
	})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("%d inserted, %d updated in %s\n", job.Data.RowsInserted, job.Data.RowsUpdated, job.Duration().Round(1e6))

	exampleutil.Section("Export as Parquet")
	out := filepath.Join(os.TempDir(), "sites-export.parquet")
	export, err := client.Export(ctx, turbobulk.ExportRequest{
		Model: "dcim.site", Filters: map[string]any{"name__startswith": flags.Prefix + "-"},
		Fields: []string{"id", "name", "status"}, Format: turbobulk.FormatParquet, OutputPath: out,
	})
	if err != nil {
		exampleutil.Exit(err)
	}
	rows, err := parquet.ReadFile[siteOut](export.Path)
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("%d rows read back from %s (%d bytes); first: %+v\n", len(rows), export.Path, export.FileSizeBytes, rows[0])
}
