// Command device-inventory loads a device inventory: it resolves the foreign
// keys a device needs through NetBox's REST API, streams a large JSONL file,
// and attaches tags and custom field data.
//
//	go run ./device-inventory --count 1000 --site my-site --prefix inv
//
// The site, a manufacturer/device type and a device role are created when they
// do not exist yet (named after --prefix).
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

type device struct {
	Name            string         `json:"name"`
	DeviceTypeID    int            `json:"device_type_id"`
	RoleID          int            `json:"role_id"`
	SiteID          int            `json:"site_id"`
	Status          string         `json:"status"`
	Serial          string         `json:"serial"`
	CustomFieldData map[string]any `json:"custom_field_data,omitempty"`
	Tags            []string       `json:"_tags,omitempty"`
}

type ref struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
	Slug string `json:"slug"`
}

func main() {
	flags := exampleutil.Define("inv")
	count := flag.Int("count", 1000, "number of devices")
	siteSlug := flag.String("site", "", "slug of an existing site (default: create <prefix>-site)")
	tag := flag.String("tag", "", "slug of an existing tag to apply to every device (optional)")
	flag.Parse()

	client, err := flags.Client("device-inventory")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	exampleutil.Section("Resolving foreign keys")
	site, err := ensure(ctx, client, "/api/dcim/sites/", *siteSlug, map[string]any{"name": flags.Prefix + "-site", "slug": flags.Prefix + "-site", "status": "active"})
	if err != nil {
		exampleutil.Exit(err)
	}
	manufacturer, err := ensure(ctx, client, "/api/dcim/manufacturers/", "", map[string]any{"name": flags.Prefix + "-mfr", "slug": flags.Prefix + "-mfr"})
	if err != nil {
		exampleutil.Exit(err)
	}
	deviceType, err := ensure(ctx, client, "/api/dcim/device-types/", "", map[string]any{"manufacturer": manufacturer.ID, "model": flags.Prefix + "-type", "slug": flags.Prefix + "-type", "u_height": 1})
	if err != nil {
		exampleutil.Exit(err)
	}
	role, err := ensure(ctx, client, "/api/dcim/device-roles/", "", map[string]any{"name": flags.Prefix + "-role", "slug": flags.Prefix + "-role"})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("site=%d device_type=%d role=%d\n", site.ID, deviceType.ID, role.ID)

	exampleutil.Section(fmt.Sprintf("Writing %d devices", *count))
	// Stream rows through a JSONLWriter rather than building a slice, which is
	// how a real inventory source (CSV, database, API) would be consumed.
	path := filepath.Join(os.TempDir(), "devices.jsonl.gz")
	w, err := turbobulk.CreateJSONL(path)
	if err != nil {
		exampleutil.Exit(err)
	}
	for i := 1; i <= *count; i++ {
		row := device{
			Name:         fmt.Sprintf("%s-%05d", flags.Prefix, i),
			DeviceTypeID: deviceType.ID,
			RoleID:       role.ID,
			SiteID:       site.ID,
			Status:       "active",
			Serial:       fmt.Sprintf("SN%08d", i),
			// Custom field names must exist on dcim.device; unknown keys are
			// stored but never shown. Leave the map empty if you have none.
		}
		if *tag != "" {
			row.Tags = []string{*tag}
		}
		if err := w.Encode(row); err != nil {
			exampleutil.Exit(err)
		}
	}
	if err := w.Close(); err != nil {
		exampleutil.Exit(err)
	}

	exampleutil.Section("Loading")
	job, err := client.Load(ctx, turbobulk.LoadRequest{
		Model:    "dcim.device",
		DataPath: path,
		// Upsert on the natural key so re-running the example updates rather
		// than fails on duplicates. Device names are unique per (site, tenant)
		// with NULLS NOT DISTINCT, which only the named constraint expresses.
		Mode:               turbobulk.ModeUpsert,
		ConflictConstraint: "dcim_device_unique_name_site_tenant",
		// The post-merge hooks replicate Device.save() side effects (rack
		// location, airflow and platform defaults) in bulk SQL.
		ApplySaveHooks: turbobulk.Bool(true),
		Progress:       turbobulk.LogProgress(os.Stdout),
	})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("\n%d inserted, %d updated, %d tags applied in %s\n", job.Data.RowsInserted, job.Data.RowsUpdated, job.Data.TagsProcessed, job.Duration().Round(1e6))
	for name, hook := range job.Data.PostHooks {
		switch {
		case hook.Skipped:
			fmt.Printf("  hook %-22s skipped (%s)\n", name, hook.Reason)
		case hook.Success:
			fmt.Printf("  hook %-22s ok %s\n", name, hook.Message)
		default:
			fmt.Printf("  hook %-22s FAILED %s\n", name, hook.Error)
		}
	}
}

// ensure returns the object with the given slug, creating it from body when
// the slug is empty or nothing matches. It uses the client's REST helpers,
// which share the client's auth, retry and timeout configuration.
func ensure(ctx context.Context, client *turbobulk.Client, endpoint, slug string, body map[string]any) (*ref, error) {
	lookup := slug
	if lookup == "" {
		lookup, _ = body["slug"].(string)
	}
	existing, err := turbobulk.RESTList[ref](ctx, client, endpoint, url.Values{"slug": {lookup}})
	if err != nil {
		return nil, err
	}
	if len(existing) > 0 {
		return &existing[0], nil
	}
	if slug != "" {
		return nil, fmt.Errorf("no object with slug %q at %s", slug, endpoint)
	}
	var created ref
	if err := client.RESTPost(ctx, endpoint, body, &created); err != nil {
		return nil, err
	}
	fmt.Printf("created %s %s (id %d)\n", endpoint, created.Slug, created.ID)
	return &created, nil
}
