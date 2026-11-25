// Command cable-connections cables up pairs of free interfaces in two phases:
// load dcim.cable rows, export them to learn their ids, then load one
// dcim.cabletermination row per cable end.
//
//	go run ./interface-bulk --prefix cab      # provide devices with interfaces
//	go run ./cable-connections --prefix cab --max-cables 50
//
// A termination row needs cable_id, cable_end ("A" or "B"), termination_type_id
// (the ContentType id of dcim.interface) and termination_id (the interface id).
// The fix_cable_links post-hook then writes the interface's cable and peer
// columns, and rebuild_cable_paths traces the paths.
package main

import (
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

type iface struct {
	ID     int    `json:"id"`
	Name   string `json:"name"`
	Device struct {
		Name string `json:"name"`
	} `json:"device"`
}

type cable struct {
	Type   string `json:"type"`
	Status string `json:"status"`
	Label  string `json:"label"`
	Color  string `json:"color"`
}

type termination struct {
	CableID           int    `json:"cable_id"`
	CableEnd          string `json:"cable_end"`
	TerminationTypeID int    `json:"termination_type_id"`
	TerminationID     int    `json:"termination_id"`
}

type exportedCable struct {
	ID    int    `json:"id"`
	Label string `json:"label"`
}

func main() {
	flags := exampleutil.Define("cab")
	maxCables := flag.Int("max-cables", 50, "cables to create")
	cableType := flag.String("cable-type", "cat6a", "NetBox cable type")
	flag.Parse()

	client, err := flags.Client("cable-connections")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	exampleutil.Section("Free interfaces")
	// Interfaces cannot be filtered by device-name prefix over REST, so find the
	// devices first and ask for interfaces on exactly those ids. Never cable
	// interfaces you did not create.
	type device struct {
		ID int `json:"id"`
	}
	devices, err := turbobulk.RESTList[device](ctx, client, "/api/dcim/devices/", url.Values{"name__isw": {flags.Prefix + "-"}, "brief": {"1"}})
	if err != nil {
		exampleutil.Exit(err)
	}
	params := url.Values{"cabled": {"false"}, "limit": {fmt.Sprint(*maxCables * 2)}, "ordering": {"id"}}
	for _, d := range devices {
		params.Add("device_id", fmt.Sprint(d.ID))
	}
	var free []iface
	if len(devices) > 0 {
		if free, err = turbobulk.RESTList[iface](ctx, client, "/api/dcim/interfaces/", params); err != nil {
			exampleutil.Exit(err)
		}
	}
	if len(free) > *maxCables*2 {
		free = free[:*maxCables*2]
	}
	if len(free) < 2 {
		stop()
		exampleutil.Exit(fmt.Errorf("fewer than two uncabled interfaces on devices named %s-*; run ./interface-bulk --prefix %s first", flags.Prefix, flags.Prefix))
	}
	pairs := len(free) / 2
	fmt.Printf("%d uncabled interfaces -> %d cables; first: %s:%s <-> %s:%s\n", len(free), pairs, free[0].Device.Name, free[0].Name, free[1].Device.Name, free[1].Name)

	interfaceType, err := client.ObjectTypeID(ctx, "dcim", "interface")
	if err != nil {
		exampleutil.Exit(err)
	}
	label := func(i int) string {
		a, b := free[2*i], free[2*i+1]
		return fmt.Sprintf("%s-%s-%s-%s-%s", flags.Prefix, a.Device.Name, a.Name, b.Device.Name, b.Name)
	}

	exampleutil.Section("Phase 1: cables")
	cablePath := filepath.Join(os.TempDir(), "cables.jsonl.gz")
	w, err := turbobulk.CreateJSONL(cablePath)
	if err != nil {
		exampleutil.Exit(err)
	}
	for i := 0; i < pairs; i++ {
		if err := w.Encode(cable{*cableType, "connected", label(i), "0000ff"}); err != nil {
			exampleutil.Exit(err)
		}
	}
	if err := w.Close(); err != nil {
		exampleutil.Exit(err)
	}
	job, err := client.Load(ctx, turbobulk.LoadRequest{Model: "dcim.cable", DataPath: cablePath, Progress: turbobulk.LogProgress(os.Stdout)})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("%d cables created\n", job.Data.RowsInserted)

	exampleutil.Section("Phase 2: cable ids")
	export, err := client.Export(ctx, turbobulk.ExportRequest{Model: "dcim.cable", Filters: map[string]any{"label__startswith": flags.Prefix + "-"}, Fields: []string{"id", "label"}, ForceRefresh: true})
	if err != nil {
		exampleutil.Exit(err)
	}
	defer func() { _ = os.Remove(export.Path) }()
	exported, err := turbobulk.ReadJSONL[exportedCable](export.Path)
	if err != nil {
		exampleutil.Exit(err)
	}
	ids := make(map[string]int, len(exported))
	for _, c := range exported {
		ids[c.Label] = c.ID
	}
	fmt.Printf("%d cable ids resolved\n", len(ids))

	exampleutil.Section("Phase 3: terminations")
	termPath := filepath.Join(os.TempDir(), "terminations.jsonl.gz")
	w, err = turbobulk.CreateJSONL(termPath)
	if err != nil {
		exampleutil.Exit(err)
	}
	for i := 0; i < pairs; i++ {
		id, ok := ids[label(i)]
		if !ok {
			fmt.Printf("  no cable id for %s\n", label(i))
			continue
		}
		for end, t := range map[string]iface{"A": free[2*i], "B": free[2*i+1]} {
			if err := w.Encode(termination{id, end, interfaceType, t.ID}); err != nil {
				exampleutil.Exit(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		exampleutil.Exit(err)
	}
	job, err = client.Load(ctx, turbobulk.LoadRequest{
		Model: "dcim.cabletermination", DataPath: termPath,
		// These hooks make the cables visible on the interfaces: the first
		// writes Interface.cable / link peers, the second traces cable paths.
		PostHooks: map[string]bool{turbobulk.HookFixCableLinks: true, turbobulk.HookRebuildCablePaths: true},
		Progress:  turbobulk.LogProgress(os.Stdout),
	})
	if err != nil {
		exampleutil.Exit(err)
	}
	fmt.Printf("\n%d terminations created in %s\n", job.Data.RowsInserted, job.Duration().Round(1e6))
	for _, name := range []string{turbobulk.HookFixCableLinks, turbobulk.HookRebuildCablePaths} {
		if h, ok := job.Data.PostHooks[name]; ok {
			fmt.Printf("  %-20s success=%v skipped=%v %s%s\n", name, h.Success, h.Skipped, h.Message, h.Reason)
		}
	}
	fmt.Printf("See %s/dcim/cables/?label__isw=%s\n", client.BaseURL(), flags.Prefix)
}
