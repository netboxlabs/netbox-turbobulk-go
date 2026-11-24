// Command post-hooks shows the two knobs that control how much of NetBox's
// save()-time behaviour a bulk load replicates, and how to read their results.
//
//	go run ./post-hooks --prefix hooks
//
// PostHooks are per-model fix-ups that run after the merge (denormalized site
// and location columns, search index, cable paths, counters). ApplySaveHooks
// replays computed-field logic from the model's save() as bulk SQL. Both are
// off by default; turn them on when the loaded rows depend on them.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

func main() {
	flags := exampleutil.Define("hooks")
	count := flag.Int("count", 100, "sites to load")
	flag.Parse()

	client, err := flags.Client("post-hooks")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	rows := make([]map[string]any, 0, *count)
	for i := 1; i <= *count; i++ {
		name := fmt.Sprintf("%s-%03d", flags.Prefix, i)
		rows = append(rows, map[string]any{"name": name, "slug": name, "status": "active"})
	}
	path := filepath.Join(os.TempDir(), "hooks.jsonl.gz")
	if err := turbobulk.WriteJSONL(path, rows); err != nil {
		exampleutil.Exit(err)
	}

	exampleutil.Section("Load with the search index hook and save hooks")
	job, err := client.Load(ctx, turbobulk.LoadRequest{
		Model:          "dcim.site",
		DataPath:       path,
		Mode:           turbobulk.ModeUpsert,
		ConflictFields: []string{"slug"},
		// Pick hooks by name. Hooks that do not apply to the model report
		// themselves as skipped rather than failing the job.
		PostHooks: map[string]bool{
			turbobulk.HookRebuildSearchIndex: true,
			turbobulk.HookFixDenormalized:    true,
			turbobulk.HookRebuildCablePaths:  false,
		},
		ApplySaveHooks: turbobulk.Bool(true),
		Progress:       turbobulk.LogProgress(os.Stdout),
	})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("\n%d inserted, %d updated; save hooks applied to %d rows\n", job.Data.RowsInserted, job.Data.RowsUpdated, job.Data.SaveHooksApplied)
	for name, hook := range job.Data.PostHooks {
		switch {
		case hook.Skipped:
			fmt.Printf("  %-22s skipped: %s\n", name, hook.Reason)
		case hook.Success:
			n, _ := hook.Int("reindexed")
			fmt.Printf("  %-22s ok (%s, %d reindexed)\n", name, hook.Message, n)
		default:
			fmt.Printf("  %-22s failed: %s\n", name, hook.Error)
		}
	}

	exampleutil.Section("Maximum-throughput load: no hooks, no changelog, no events")
	job, err = client.Load(ctx, turbobulk.LoadRequest{
		Model:            "dcim.site",
		DataPath:         path,
		Mode:             turbobulk.ModeUpsert,
		ConflictFields:   []string{"slug"},
		PostHooks:        map[string]bool{}, // explicitly none
		CreateChangelogs: turbobulk.Bool(false),
		DispatchEvents:   turbobulk.Bool(false),
	})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("%d rows in %s, %d changelog entries, event job %q\n", job.Data.RowsProcessed, job.Duration().Round(1e6), job.Data.ChangelogsCreated, job.Data.EventDispatchJobID)
}
