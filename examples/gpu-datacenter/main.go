// Command gpu-datacenter is an iterative cabling design tool for a spine-leaf
// GPU cluster, the workload TurboBulk was built for. The design lives in
// NetBox so the whole team can review it; when it changes, the cables are
// deleted and pushed again.
//
//	go run ./gpu-datacenter --prefix gdc setup      # site, manufacturer, device types, roles
//	go run ./gpu-datacenter --prefix gdc devices    # devices and interfaces
//	go run ./gpu-datacenter --prefix gdc push       # cables and terminations
//	go run ./gpu-datacenter --prefix gdc status
//	go run ./gpu-datacenter --prefix gdc delete     # cables only, ready for a new push
//	go run ./gpu-datacenter --prefix gdc teardown   # everything with the prefix
//
// The default size is a one-pod fabric of 8 devices and 24 cables that runs in
// seconds; --full selects the Python example's 8-pod, 35,000-cable topology,
// and the --pods/--spines-per-pod/... flags scale it to the 200,000 cables the
// design was written for. Every file is streamed, so the size is bounded by
// NetBox, not by this program's memory.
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
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/topology"
)

type ref struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
	Slug string `json:"slug"`
}

type idRow struct {
	ID int `json:"id"`
}

type tool struct {
	client *turbobulk.Client
	topo   topology.Config
}

func main() {
	flags := exampleutil.Define("gdc")
	full := flag.Bool("full", false, "use the full 8-pod topology instead of the small default")
	pods := flag.Int("pods", 0, "override: pods")
	spines := flag.Int("spines-per-pod", 0, "override: spine switches per pod")
	leaves := flag.Int("leaves-per-pod", 0, "override: leaf switches per pod")
	servers := flag.Int("gpu-servers-per-leaf", 0, "override: GPU servers per leaf")
	nics := flag.Int("nics-per-gpu-server", 0, "override: fabric NICs per GPU server")
	spinePorts := flag.Int("spine-ports", 0, "override: ports per spine switch")
	leafPorts := flag.Int("leaf-ports", 0, "override: ports per leaf switch")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: gpu-datacenter [flags] setup|devices|push|status|delete|teardown\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}

	topo := topology.Small(flags.Prefix)
	if *full {
		topo = topology.Default(flags.Prefix)
	}
	for _, o := range []struct {
		v *int
		p *int
	}{{pods, &topo.Pods}, {spines, &topo.SpinesPerPod}, {leaves, &topo.LeavesPerPod}, {servers, &topo.GPUServersPerLeaf}, {nics, &topo.NICsPerGPUServer}, {spinePorts, &topo.SpinePorts}, {leafPorts, &topo.LeafPorts}} {
		if *o.v > 0 {
			*o.p = *o.v
		}
	}
	if err := topo.Validate(); err != nil {
		exampleutil.Exit(err)
	}

	client, err := flags.Client("gpu-datacenter")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()
	t := &tool{client: client, topo: topo}
	fmt.Print(topo.Summary())

	var cmdErr error
	switch flag.Arg(0) {
	case "setup":
		cmdErr = t.setup(ctx)
	case "devices":
		cmdErr = t.devices(ctx)
	case "push":
		cmdErr = t.push(ctx)
	case "status":
		cmdErr = t.status(ctx)
	case "delete":
		cmdErr = t.deleteCables(ctx)
	case "teardown":
		cmdErr = t.teardown(ctx)
	default:
		cmdErr = fmt.Errorf("unknown command %q", flag.Arg(0))
	}
	if cmdErr != nil {
		exampleutil.Exit(cmdErr)
	}
}

// setup creates the reference objects through the REST API; they are few and
// have their own validation, so bulk loading buys nothing here.
func (t *tool) setup(ctx context.Context) error {
	exampleutil.Section("setup")
	if _, err := t.ensure(ctx, "/api/dcim/sites/", t.topo.Prefix+"-datacenter", map[string]any{"name": t.topo.Prefix + "-datacenter", "slug": t.topo.Prefix + "-datacenter", "status": "active", "description": "GPU datacenter for the TurboBulk example"}); err != nil {
		return err
	}
	mfr, err := t.ensure(ctx, "/api/dcim/manufacturers/", t.topo.Prefix, map[string]any{"name": t.topo.Prefix, "slug": t.topo.Prefix})
	if err != nil {
		return err
	}
	for _, dt := range t.topo.DeviceTypes(mfr.ID) {
		if _, err := t.ensure(ctx, "/api/dcim/device-types/", dt.Slug, map[string]any{"manufacturer": mfr.ID, "model": dt.Model, "slug": dt.Slug, "u_height": dt.UHeight}); err != nil {
			return err
		}
	}
	for _, r := range t.topo.Roles() {
		if _, err := t.ensure(ctx, "/api/dcim/device-roles/", r.Slug, map[string]any{"name": r.Name, "slug": r.Slug, "color": r.Color}); err != nil {
			return err
		}
	}
	fmt.Println("setup complete")
	return nil
}

func (t *tool) devices(ctx context.Context) error {
	exampleutil.Section("devices")
	site, typeIDs, roleIDs, err := t.references(ctx)
	if err != nil {
		return err
	}
	devPath := filepath.Join(os.TempDir(), "gdc-devices.jsonl.gz")
	n, err := stream(devPath, func(emit func(any) error) error {
		return t.topo.Devices(site.ID, typeIDs, roleIDs, func(d topology.Device) error { return emit(d) })
	})
	if err != nil {
		return err
	}
	job, err := t.client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.device", DataPath: devPath, Mode: turbobulk.ModeUpsert, ConflictConstraint: "dcim_device_unique_name_site_tenant", CreateChangelogs: turbobulk.Bool(false), Progress: turbobulk.LogProgress(os.Stdout)})
	if err != nil {
		return err
	}
	report("devices", n, job)

	deviceIDs, err := t.deviceIDs(ctx)
	if err != nil {
		return err
	}
	ifPath := filepath.Join(os.TempDir(), "gdc-interfaces.jsonl.gz")
	n, err = stream(ifPath, func(emit func(any) error) error {
		return t.topo.Interfaces(deviceIDs, func(i topology.Interface) error { return emit(i) })
	})
	if err != nil {
		return err
	}
	job, err = t.client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.interface", DataPath: ifPath, Mode: turbobulk.ModeUpsert, ConflictFields: []string{"device_id", "name"}, CreateChangelogs: turbobulk.Bool(false), Progress: turbobulk.LogProgress(os.Stdout)})
	if err != nil {
		return err
	}
	report("interfaces", n, job)
	return nil
}

func (t *tool) push(ctx context.Context) error {
	exampleutil.Section("push: interface map")
	type iface struct {
		ID     int    `json:"id"`
		Name   string `json:"name"`
		Device struct {
			Name string `json:"name"`
		} `json:"device"`
	}
	// The REST interface filterset has no device-name-prefix lookup, so resolve
	// the device ids first and filter on those.
	deviceIDs, err := t.deviceIDs(ctx)
	if err != nil {
		return err
	}
	params := url.Values{}
	for _, id := range deviceIDs {
		params.Add("device_id", fmt.Sprint(id))
	}
	var ifaces []iface
	if len(params) > 0 {
		if ifaces, err = turbobulk.RESTList[iface](ctx, t.client, "/api/dcim/interfaces/", params); err != nil {
			return err
		}
	}
	if len(ifaces) == 0 {
		return fmt.Errorf("no interfaces named %s-*; run devices first", t.topo.Prefix)
	}
	interfaceIDs := make(map[string]int, len(ifaces))
	for _, i := range ifaces {
		interfaceIDs[i.Device.Name+":"+i.Name] = i.ID
	}
	interfaceType, err := t.client.ObjectTypeID(ctx, "dcim", "interface")
	if err != nil {
		return err
	}
	fmt.Printf("%d interfaces, dcim.interface content type %d\n", len(interfaceIDs), interfaceType)

	// Dry run first: a design review tool should never half-apply a plan.
	exampleutil.Section("push: dry run")
	cablePath := filepath.Join(os.TempDir(), "gdc-cables.jsonl.gz")
	n, err := stream(cablePath, func(emit func(any) error) error {
		return t.topo.Cables(func(c topology.Cable) error { return emit(c) })
	})
	if err != nil {
		return err
	}
	check, err := t.client.Validate(ctx, turbobulk.LoadRequest{Model: "dcim.cable", DataPath: cablePath})
	if err != nil {
		return err
	}
	if err := check.Err(); err != nil {
		return err
	}
	fmt.Printf("%d cables valid\n", check.Rows)

	exampleutil.Section("push: cables")
	job, err := t.client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.cable", DataPath: cablePath, CreateChangelogs: turbobulk.Bool(false), Progress: turbobulk.LogProgress(os.Stdout)})
	if err != nil {
		return err
	}
	report("cables", n, job)

	exampleutil.Section("push: cable ids")
	type exported struct {
		ID    int    `json:"id"`
		Label string `json:"label"`
	}
	export, err := t.client.Export(ctx, turbobulk.ExportRequest{Model: "dcim.cable", Filters: map[string]any{"label__startswith": t.topo.Prefix + "-"}, Fields: []string{"id", "label"}, ForceRefresh: true})
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(export.Path) }()
	cableIDs := map[string]int{}
	r, err := turbobulk.OpenJSONL(export.Path)
	if err != nil {
		return err
	}
	for {
		var row exported
		if err := r.Decode(&row); err != nil {
			break
		}
		cableIDs[row.Label] = row.ID
	}
	_ = r.Close()
	fmt.Printf("%d cable ids\n", len(cableIDs))

	exampleutil.Section("push: terminations")
	termPath := filepath.Join(os.TempDir(), "gdc-terminations.jsonl.gz")
	var skipped int
	n, err = stream(termPath, func(emit func(any) error) error {
		var err error
		skipped, err = t.topo.Terminations(cableIDs, interfaceIDs, interfaceType, func(term topology.Termination) error { return emit(term) })
		return err
	})
	if err != nil {
		return err
	}
	if skipped > 0 {
		fmt.Printf("warning: %d links skipped for missing cable or interface ids\n", skipped)
	}
	job, err = t.client.Load(ctx, turbobulk.LoadRequest{
		Model: "dcim.cabletermination", DataPath: termPath, CreateChangelogs: turbobulk.Bool(false),
		PostHooks: map[string]bool{turbobulk.HookFixCableLinks: true, turbobulk.HookRebuildCablePaths: true},
		Progress:  turbobulk.LogProgress(os.Stdout),
	})
	if err != nil {
		return err
	}
	report("terminations", n, job)
	fmt.Printf("\nDesign pushed. Review at %s/dcim/cables/?label__isw=%s\n", t.client.BaseURL(), t.topo.Prefix)
	return nil
}

func (t *tool) status(ctx context.Context) error {
	exampleutil.Section("status")
	cables, err := t.count(ctx, "/api/dcim/cables/", url.Values{"label__isw": {t.topo.Prefix + "-"}})
	if err != nil {
		return err
	}
	devices, err := t.count(ctx, "/api/dcim/devices/", url.Values{"name__isw": {t.topo.Prefix + "-"}})
	if err != nil {
		return err
	}
	fmt.Printf("devices %d/%d, cables %d/%d\n", devices, t.topo.TotalDevices(), cables, t.topo.TotalCables())
	switch {
	case cables == 0:
		fmt.Println("no cables yet: run push")
	case cables < t.topo.TotalCables():
		fmt.Printf("%d cables missing\n", t.topo.TotalCables()-cables)
	default:
		fmt.Println("cable design complete")
	}
	return nil
}

// deleteCables removes terminations, then cables. The interfaces keep their
// (now dangling) cable_id unless nullable FKs are cascaded, so that is on.
func (t *tool) deleteCables(ctx context.Context) error {
	exampleutil.Section("delete cables")
	cables, err := t.exportIDs(ctx, "dcim.cable", map[string]any{"label__startswith": t.topo.Prefix + "-"})
	if err != nil {
		return err
	}
	if len(cables) == 0 {
		fmt.Println("no cables to delete")
		return nil
	}
	terms, err := t.exportIDs(ctx, "dcim.cabletermination", map[string]any{"cable__label__startswith": t.topo.Prefix + "-"})
	if err != nil {
		return err
	}
	if len(terms) > 0 {
		job, err := t.client.Delete(ctx, turbobulk.DeleteRequest{Model: "dcim.cabletermination", DataPath: writeIDs(terms, "gdc-del-terms"), CreateChangelogs: turbobulk.Bool(false), Progress: turbobulk.LogProgress(os.Stdout)})
		if err != nil {
			return err
		}
		report("terminations deleted", len(terms), job)
	}
	job, err := t.client.Delete(ctx, turbobulk.DeleteRequest{Model: "dcim.cable", DataPath: writeIDs(cables, "gdc-del-cables"), CascadeNullableFKs: turbobulk.Bool(true), CreateChangelogs: turbobulk.Bool(false), PostHooks: map[string]bool{turbobulk.HookRebuildCablePaths: true}, Progress: turbobulk.LogProgress(os.Stdout)})
	if err != nil {
		return err
	}
	report("cables deleted", len(cables), job)
	fmt.Printf("%d interface references cleared; ready for a new push\n", job.Data.FKsNullified)
	return nil
}

func (t *tool) teardown(ctx context.Context) error {
	if err := t.deleteCables(ctx); err != nil {
		return err
	}
	exampleutil.Section("teardown")
	for _, step := range []struct {
		model  string
		filter map[string]any
	}{
		{"dcim.interface", map[string]any{"device__name__startswith": t.topo.Prefix + "-"}},
		{"dcim.device", map[string]any{"name__startswith": t.topo.Prefix + "-"}},
	} {
		ids, err := t.exportIDs(ctx, step.model, step.filter)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			continue
		}
		job, err := t.client.Delete(ctx, turbobulk.DeleteRequest{Model: step.model, DataPath: writeIDs(ids, "gdc-del"), CreateChangelogs: turbobulk.Bool(false)})
		if err != nil {
			return err
		}
		fmt.Printf("%-24s %d deleted in %s\n", step.model, job.Data.RowsDeleted, job.Duration().Round(time.Millisecond))
	}
	// Reference objects go through REST: a handful of rows with FK ordering.
	for _, step := range []struct {
		endpoint string
		filter   url.Values
	}{
		{"/api/dcim/device-types/", url.Values{"slug__isw": {t.topo.Prefix + "-"}}},
		{"/api/dcim/device-roles/", url.Values{"slug__isw": {t.topo.Prefix + "-"}}},
		{"/api/dcim/manufacturers/", url.Values{"slug": {t.topo.Prefix}}},
		{"/api/dcim/sites/", url.Values{"slug": {t.topo.Prefix + "-datacenter"}}},
	} {
		step.filter.Set("brief", "1")
		ids, err := turbobulk.RESTList[idRow](ctx, t.client, step.endpoint, step.filter)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			continue
		}
		if err := t.client.RESTDelete(ctx, step.endpoint, ids); err != nil {
			return err
		}
		fmt.Printf("%-24s %d deleted\n", step.endpoint, len(ids))
	}
	fmt.Println("teardown complete")
	return nil
}

// Helpers.

func (t *tool) ensure(ctx context.Context, endpoint, slug string, body map[string]any) (*ref, error) {
	existing, err := turbobulk.RESTList[ref](ctx, t.client, endpoint, url.Values{"slug": {slug}})
	if err != nil {
		return nil, err
	}
	if len(existing) > 0 {
		return &existing[0], nil
	}
	var created ref
	if err := t.client.RESTPost(ctx, endpoint, body, &created); err != nil {
		return nil, fmt.Errorf("creating %s %s: %w", endpoint, slug, err)
	}
	fmt.Printf("created %-24s %s\n", endpoint, slug)
	return &created, nil
}

func (t *tool) references(ctx context.Context) (*ref, map[string]int, map[string]int, error) {
	sites, err := turbobulk.RESTList[ref](ctx, t.client, "/api/dcim/sites/", url.Values{"slug": {t.topo.Prefix + "-datacenter"}})
	if err != nil {
		return nil, nil, nil, err
	}
	if len(sites) == 0 {
		return nil, nil, nil, fmt.Errorf("site %s-datacenter not found; run setup first", t.topo.Prefix)
	}
	bySlug := func(endpoint string) (map[string]int, error) {
		items, err := turbobulk.RESTList[ref](ctx, t.client, endpoint, url.Values{"slug__isw": {t.topo.Prefix + "-"}})
		if err != nil {
			return nil, err
		}
		out := make(map[string]int, len(items))
		for _, it := range items {
			out[it.Slug] = it.ID
		}
		return out, nil
	}
	types, err := bySlug("/api/dcim/device-types/")
	if err != nil {
		return nil, nil, nil, err
	}
	roles, err := bySlug("/api/dcim/device-roles/")
	if err != nil {
		return nil, nil, nil, err
	}
	for _, slug := range []string{t.topo.SpineTypeSlug(), t.topo.LeafTypeSlug(), t.topo.GPUTypeSlug()} {
		if types[slug] == 0 {
			return nil, nil, nil, fmt.Errorf("device type %s not found; run setup with the same topology flags", slug)
		}
	}
	return &sites[0], types, roles, nil
}

func (t *tool) deviceIDs(ctx context.Context) (map[string]int, error) {
	devices, err := turbobulk.RESTList[ref](ctx, t.client, "/api/dcim/devices/", url.Values{"name__isw": {t.topo.Prefix + "-"}, "brief": {"1"}})
	if err != nil {
		return nil, err
	}
	out := make(map[string]int, len(devices))
	for _, d := range devices {
		out[d.Name] = d.ID
	}
	return out, nil
}

func (t *tool) count(ctx context.Context, endpoint string, filter url.Values) (int, error) {
	var page struct {
		Count int `json:"count"`
	}
	filter.Set("limit", "1")
	err := t.client.RESTGet(ctx, endpoint, filter, &page)
	return page.Count, err
}

// exportIDs uses a TurboBulk export to fetch primary keys: for 200,000 cables
// that is one job rather than 200 REST pages.
func (t *tool) exportIDs(ctx context.Context, model string, filter map[string]any) ([]idRow, error) {
	export, err := t.client.Export(ctx, turbobulk.ExportRequest{Model: model, Filters: filter, Fields: []string{"id"}, ForceRefresh: true})
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(export.Path) }()
	return turbobulk.ReadJSONL[idRow](export.Path)
}

// stream writes rows produced by generate to a gzipped JSONL file and returns
// the row count.
func stream(path string, generate func(emit func(any) error) error) (int, error) {
	w, err := turbobulk.CreateJSONL(path)
	if err != nil {
		return 0, err
	}
	if err := generate(w.Encode); err != nil {
		_ = w.Close()
		return 0, err
	}
	return int(w.Rows()), w.Close()
}

func writeIDs(ids []idRow, name string) string {
	path := filepath.Join(os.TempDir(), name+".jsonl.gz")
	if err := turbobulk.WriteJSONL(path, ids); err != nil {
		exampleutil.Exit(err)
	}
	return path
}

func report(what string, generated int, job *turbobulk.Job) {
	d := job.Data
	rows := d.RowsInserted + d.RowsUpdated + d.RowsDeleted
	rate := 0.0
	if s := job.Duration().Seconds(); s > 0 {
		rate = float64(rows) / s
	}
	fmt.Printf("%-24s %d generated, %d applied in %s (%.0f rows/s)\n", what, generated, rows, job.Duration().Round(time.Millisecond), rate)
}
