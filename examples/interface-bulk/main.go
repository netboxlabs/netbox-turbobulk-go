// Command interface-bulk shows dependency ordering: devices must exist before
// their interfaces, and the interface rows carry the parent's id.
//
//	go run ./interface-bulk --prefix ifb --devices 10 --per-device 8 --profile server
//
// It resolves (or creates) a site, manufacturer, device type and role, loads
// the devices, looks their ids up through the REST API, then loads the
// interfaces. Required interface columns are device_id, name and type (a
// NetBox InterfaceTypeChoices value such as "1000base-t").
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"net/url"
	"os"
	"path/filepath"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

// Interface type profiles, matching NetBox's InterfaceTypeChoices.
var profiles = map[string][]string{
	"server":     {"1000base-t", "10gbase-t", "25gbase-x-sfp28"},
	"switch":     {"10gbase-x-sfpp", "25gbase-x-sfp28", "100gbase-x-qsfp28", "400gbase-x-qsfpdd"},
	"gpu_server": {"100gbase-x-qsfp28", "400gbase-x-qsfpdd", "800gbase-x-osfp"},
}

type device struct {
	Name         string `json:"name"`
	DeviceTypeID int    `json:"device_type_id"`
	RoleID       int    `json:"role_id"`
	SiteID       int    `json:"site_id"`
	Status       string `json:"status"`
}

type iface struct {
	DeviceID    int    `json:"device_id"`
	Name        string `json:"name"`
	Type        string `json:"type"`
	Enabled     bool   `json:"enabled"`
	Description string `json:"description"`
}

type ref struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
	Slug string `json:"slug"`
}

func main() {
	flags := exampleutil.Define("ifb")
	devices := flag.Int("devices", 10, "devices to create")
	perDevice := flag.Int("per-device", 8, "interfaces per device")
	profile := flag.String("profile", "server", "interface type profile: server, switch or gpu_server")
	flag.Parse()
	types, ok := profiles[*profile]
	if !ok {
		exampleutil.Exit(fmt.Errorf("unknown profile %q", *profile))
	}

	client, err := flags.Client("interface-bulk")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	exampleutil.Section("Step 1: reference objects")
	site, err := ensure(ctx, client, "/api/dcim/sites/", map[string]any{"name": flags.Prefix + "-site", "slug": flags.Prefix + "-site", "status": "active"})
	if err != nil {
		exampleutil.Exit(err)
	}
	mfr, err := ensure(ctx, client, "/api/dcim/manufacturers/", map[string]any{"name": flags.Prefix + "-mfr", "slug": flags.Prefix + "-mfr"})
	if err != nil {
		exampleutil.Exit(err)
	}
	dtype, err := ensure(ctx, client, "/api/dcim/device-types/", map[string]any{"manufacturer": mfr.ID, "model": flags.Prefix + "-type", "slug": flags.Prefix + "-type", "u_height": 1})
	if err != nil {
		exampleutil.Exit(err)
	}
	role, err := ensure(ctx, client, "/api/dcim/device-roles/", map[string]any{"name": flags.Prefix + "-role", "slug": flags.Prefix + "-role"})
	if err != nil {
		exampleutil.Exit(err)
	}

	exampleutil.Section(fmt.Sprintf("Step 2: %d devices", *devices))
	devPath := filepath.Join(os.TempDir(), "ifb-devices.jsonl.gz")
	w, err := turbobulk.CreateJSONL(devPath)
	if err != nil {
		exampleutil.Exit(err)
	}
	for i := 1; i <= *devices; i++ {
		if err := w.Encode(device{fmt.Sprintf("%s-%03d", flags.Prefix, i), dtype.ID, role.ID, site.ID, "active"}); err != nil {
			exampleutil.Exit(err)
		}
	}
	if err := w.Close(); err != nil {
		exampleutil.Exit(err)
	}
	// Devices are unique per (name, site, tenant) with NULLS NOT DISTINCT, which
	// a plain column list cannot express, so name the constraint instead.
	job, err := client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.device", DataPath: devPath, Mode: turbobulk.ModeUpsert, ConflictConstraint: "dcim_device_unique_name_site_tenant", Progress: turbobulk.LogProgress(os.Stdout)})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("%d devices inserted, %d updated\n", job.Data.RowsInserted, job.Data.RowsUpdated)

	// The ids are only known after the load; fetch them with the REST helper.
	loaded, err := turbobulk.RESTList[ref](ctx, client, "/api/dcim/devices/", url.Values{"name__isw": {flags.Prefix + "-"}, "site_id": {fmt.Sprint(site.ID)}, "brief": {"1"}})
	if err != nil {
		exampleutil.Exit(err)
	}

	exampleutil.Section(fmt.Sprintf("Step 3: %d interfaces per device", *perDevice))
	ifPath := filepath.Join(os.TempDir(), "ifb-interfaces.jsonl.gz")
	w, err = turbobulk.CreateJSONL(ifPath)
	if err != nil {
		exampleutil.Exit(err)
	}
	rng := rand.New(rand.NewSource(1)) //nolint:gosec // deterministic sample data
	for _, d := range loaded {
		for i := 1; i <= *perDevice; i++ {
			row := iface{DeviceID: d.ID, Name: fmt.Sprintf("eth%d", i), Type: types[rng.Intn(len(types))], Enabled: true, Description: fmt.Sprintf("Interface %d on %s", i, d.Name)}
			if err := w.Encode(row); err != nil {
				exampleutil.Exit(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		exampleutil.Exit(err)
	}
	// Interfaces are unique per (device, name), so the same natural key makes
	// re-runs idempotent.
	job, err = client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.interface", DataPath: ifPath, Mode: turbobulk.ModeUpsert, ConflictFields: []string{"device_id", "name"}, Progress: turbobulk.LogProgress(os.Stdout)})
	if err != nil {
		exampleutil.Exit(err)
	}
	total := job.Data.RowsInserted + job.Data.RowsUpdated
	fmt.Printf("\n%d interfaces (%d new) in %s, %.0f rows/s\n", total, job.Data.RowsInserted, job.Duration().Round(1e6), float64(total)/job.Duration().Seconds())
	if len(loaded) > 0 {
		fmt.Printf("See %s/dcim/devices/%d/interfaces/\n", client.BaseURL(), loaded[0].ID)
	}
}

func ensure(ctx context.Context, client *turbobulk.Client, endpoint string, body map[string]any) (*ref, error) {
	slug, _ := body["slug"].(string)
	existing, err := turbobulk.RESTList[ref](ctx, client, endpoint, url.Values{"slug": {slug}})
	if err != nil {
		return nil, err
	}
	if len(existing) > 0 {
		return &existing[0], nil
	}
	var created ref
	if err := client.RESTPost(ctx, endpoint, body, &created); err != nil {
		return nil, err
	}
	fmt.Printf("created %s %s (id %d)\n", endpoint, slug, created.ID)
	return &created, nil
}
