// Example 06: GPU Datacenter Cabling Design Tool
//
// Demonstrates an iterative cabling design workflow for AI/ML datacenters:
//  1. Push ~200K cables to NetBox for review
//  2. Delete cables when changes are needed
//  3. Regenerate and rewrite cables with modifications
//  4. Repeat until design is finalized
//
// This example creates a complete GPU cluster spine-leaf fabric:
//   - Spine switches for cross-pod connectivity
//   - Leaf (ToR) switches per rack
//   - GPU servers with multiple high-speed NICs
//   - Full mesh of fiber cables
//
// Commands:
//
//	setup    - Create infrastructure (site, device types, roles)
//	devices  - Create devices and interfaces
//	push     - Generate and load cables (the main operation)
//	status   - Show current cable count
//	delete   - Delete all cables (for redesign)
//	teardown - Remove all created objects
//
// Usage:
//
//	go run ./06-gpu-datacenter-cabling setup --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//	go run ./06-gpu-datacenter-cabling devices --url $URL --token $TOKEN
//	go run ./06-gpu-datacenter-cabling push --url $URL --token $TOKEN
//	go run ./06-gpu-datacenter-cabling status --url $URL --token $TOKEN
//	go run ./06-gpu-datacenter-cabling delete --url $URL --token $TOKEN
//	go run ./06-gpu-datacenter-cabling teardown --url $URL --token $TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and omit --url/--token.
//
// Scaling:
//
//	Default topology: ~35K cables (8 pods). For ~200K cables, use --pods 40
//	or adjust the other topology flags.
//
// This example takes flags with no equivalent in the shared runner.Flags
// (--prefix with a different default, --pods, --spines-per-pod,
// --leaves-per-pod, --gpu-servers-per-leaf, --nics-per-gpu-server) and a
// positional command, so it registers its own FlagSet rather than calling
// runner.Parse, the same choice examples 03, 04, and 05 made.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/parquetutil"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/runner"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/topology"
)

// validCommands are the six subcommands this tool accepts, matching the
// Python original's argparse choices.
var validCommands = map[string]bool{
	"setup": true, "devices": true, "push": true,
	"status": true, "delete": true, "teardown": true,
}

func main() {
	fs := flag.NewFlagSet("gpu-datacenter-cabling", flag.ExitOnError)
	nbURL := fs.String("url", "", "NetBox URL (or set NETBOX_URL)")
	token := fs.String("token", "", "API token (or set NETBOX_TOKEN)")
	prefix := fs.String("prefix", "gpu-dc", "Naming prefix for created objects")
	pods := fs.Int("pods", 8, "Number of pods")
	spinesPerPod := fs.Int("spines-per-pod", 4, "Spines per pod")
	leavesPerPod := fs.Int("leaves-per-pod", 32, "Leaves per pod")
	gpuServersPerLeaf := fs.Int("gpu-servers-per-leaf", 16, "GPU servers per leaf")
	nicsPerGPUServer := fs.Int("nics-per-gpu-server", 8, "NICs per GPU server")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: %s [flags] <command>\n\n", fs.Name())
		fmt.Fprint(fs.Output(), "Commands:\n"+
			"  setup     Create infrastructure (site, device types, roles)\n"+
			"  devices   Create devices and interfaces\n"+
			"  push      Generate and load cables (the main operation)\n"+
			"  status    Show current cable count\n"+
			"  delete    Delete all cables (for redesign)\n"+
			"  teardown  Remove all created objects\n\n"+
			"Flags:\n")
		fs.PrintDefaults()
		fmt.Fprint(fs.Output(), "\nScaling: the default topology creates ~35K cables (8 pods).\n"+
			"For ~200K cables, use --pods 40 or adjust the other topology flags.\n")
	}

	// The command is a positional argument. The documented usage puts it
	// before the flags ("setup --url ... --token ..."), matching argparse's
	// positional-then-optional convention, so it is peeled off before
	// fs.Parse — the stdlib flag package stops at the first non-flag
	// argument and would otherwise never see the flags that follow it. A
	// command placed after the flags instead is still picked up, from
	// fs.Args(), for the same reason example 03 and 05's FlagSets tolerate
	// either order.
	args := os.Args[1:]
	var command string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		command, args = args[0], args[1:]
	}
	// Parse cannot fail: ExitOnError terminates the process on a bad flag,
	// and handles --help/-h by printing usage and exiting before any server
	// is contacted.
	_ = fs.Parse(args)
	if command == "" && fs.NArg() > 0 {
		command = fs.Arg(0)
	}

	if command == "" {
		fmt.Fprintln(os.Stderr, "Error: command required: setup, devices, push, status, delete, or teardown")
		fs.Usage()
		os.Exit(1)
	}
	if !validCommands[command] {
		fmt.Fprintf(os.Stderr, "Error: unknown command %q: want setup, devices, push, status, delete, or teardown\n", command)
		fs.Usage()
		os.Exit(1)
	}

	cfg := topology.Default()
	cfg.Prefix = *prefix
	cfg.Pods = *pods
	cfg.SpinesPerPod = *spinesPerPod
	cfg.LeavesPerPod = *leavesPerPod
	cfg.GPUServersPerLeaf = *gpuServersPerLeaf
	cfg.NICsPerGPUServer = *nicsPerGPUServer

	// The flags can oversubscribe the switches the default config sizes.
	// Reject that here, before any object reaches NetBox.
	if err := cfg.Validate(); err != nil {
		runner.Fatal(err)
	}

	c, err := runner.Client(runner.Flags{URL: *nbURL, Token: *token})
	if err != nil {
		runner.Fatal(err)
	}
	ctx := context.Background()
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	var runErr error
	switch command {
	case "setup":
		runErr = cmdSetup(ctx, c, cfg)
	case "devices":
		runErr = cmdDevices(ctx, c, cfg)
	case "push":
		runErr = cmdPush(ctx, c, cfg)
	case "status":
		runErr = cmdStatus(ctx, c, cfg)
	case "delete":
		runErr = cmdDelete(ctx, c, cfg)
	case "teardown":
		runErr = cmdTeardown(ctx, c, cfg)
	}
	if runErr != nil {
		runner.Fatal(runErr)
	}
}

// cmdSetup creates infrastructure: site, manufacturer, device types, and
// device roles. Each load is idempotent: a unique-constraint failure (the
// object already exists from a previous run) is reported and swallowed,
// while any other failure propagates.
func cmdSetup(ctx context.Context, c *turbobulk.Client, cfg topology.Config) error {
	fmt.Println(cfg.Summary())
	fmt.Println("Setting up infrastructure...")

	// Site.
	fmt.Println("\nCreating site...")
	siteData := map[string][]any{
		"name":        {cfg.Prefix + "-datacenter"},
		"slug":        {cfg.Prefix + "-datacenter"},
		"status":      {"active"},
		"description": {"GPU Datacenter for TurboBulk Example"},
	}
	sitePath := runner.TempPath("gpu_dc_site.parquet")
	if err := parquetutil.Create(siteData, sitePath); err != nil {
		return err
	}
	if _, err := c.Load(ctx, "dcim.site", sitePath, turbobulk.WithMode("insert"), turbobulk.WithProgress(nil)); err != nil {
		if !isUniqueViolation(err) {
			return err
		}
		fmt.Printf("  Site already exists: %s-datacenter\n", cfg.Prefix)
	} else {
		fmt.Printf("  Created site: %s-datacenter\n", cfg.Prefix)
	}

	// Manufacturer.
	fmt.Println("\nCreating manufacturer...")
	mfgData := map[string][]any{
		"name": {cfg.Prefix},
		"slug": {cfg.Prefix},
	}
	mfgPath := runner.TempPath("gpu_dc_mfg.parquet")
	if err := parquetutil.Create(mfgData, mfgPath); err != nil {
		return err
	}
	if _, err := c.Load(ctx, "dcim.manufacturer", mfgPath, turbobulk.WithMode("insert"), turbobulk.WithProgress(nil)); err != nil {
		if !isUniqueViolation(err) {
			return err
		}
		fmt.Printf("  Manufacturer already exists: %s\n", cfg.Prefix)
	} else {
		fmt.Printf("  Created manufacturer: %s\n", cfg.Prefix)
	}

	// Manufacturer ID, needed to resolve device types' manufacturer_id FK.
	mfgResp, err := c.RESTGet(ctx, "/api/dcim/manufacturers/", url.Values{"slug": {cfg.Prefix}})
	if err != nil {
		return err
	}
	mfgResults, _ := mfgResp["results"].([]any)
	if len(mfgResults) == 0 {
		return &turbobulk.ValidationError{Msg: fmt.Sprintf("turbobulk: manufacturer not found: %s", cfg.Prefix)}
	}
	mfgRow, _ := mfgResults[0].(map[string]any)
	mfgID, ok := runner.IntField(mfgRow, "id")
	if !ok {
		return &turbobulk.ValidationError{Msg: "turbobulk: manufacturer response has no numeric id"}
	}

	// Device types. topology.DeviceTypes returns "manufacturer" as a slug
	// string (a hint to resolve, per its own doc comment) rather than the
	// manufacturer_id FK the load needs, so that field is replaced with the
	// resolved ID here rather than sent as-is.
	fmt.Println("\nCreating device types...")
	deviceTypes := cfg.DeviceTypes()
	dtData := map[string][]any{
		"manufacturer_id": make([]any, len(deviceTypes)),
		"model":           make([]any, len(deviceTypes)),
		"slug":            make([]any, len(deviceTypes)),
		"u_height":        make([]any, len(deviceTypes)),
	}
	for i, dt := range deviceTypes {
		dtData["manufacturer_id"][i] = mfgID
		dtData["model"][i] = dt["model"]
		dtData["slug"][i] = dt["slug"]
		dtData["u_height"][i] = dt["u_height"]
	}
	dtPath := runner.TempPath("gpu_dc_device_types.parquet")
	if err := parquetutil.Create(dtData, dtPath); err != nil {
		return err
	}
	if _, err := c.Load(ctx, "dcim.devicetype", dtPath, turbobulk.WithMode("insert"), turbobulk.WithProgress(nil)); err != nil {
		if !isUniqueViolation(err) {
			return err
		}
		fmt.Println("  Device types already exist")
	} else {
		fmt.Printf("  Created %d device types\n", len(deviceTypes))
	}

	// Device roles.
	fmt.Println("\nCreating device roles...")
	roles := cfg.DeviceRoles()
	roleData := map[string][]any{
		"name":  make([]any, len(roles)),
		"slug":  make([]any, len(roles)),
		"color": make([]any, len(roles)),
	}
	for i, r := range roles {
		roleData["name"][i] = r["name"]
		roleData["slug"][i] = r["slug"]
		roleData["color"][i] = r["color"]
	}
	rolePath := runner.TempPath("gpu_dc_roles.parquet")
	if err := parquetutil.Create(roleData, rolePath); err != nil {
		return err
	}
	if _, err := c.Load(ctx, "dcim.devicerole", rolePath, turbobulk.WithMode("insert"), turbobulk.WithProgress(nil)); err != nil {
		if !isUniqueViolation(err) {
			return err
		}
		fmt.Println("  Device roles already exist")
	} else {
		fmt.Printf("  Created %d device roles\n", len(roles))
	}

	fmt.Println("\nSetup complete!")
	return nil
}

// cmdDevices creates devices, then interfaces, feeding the site/device-type/
// device-role IDs setup created into topology.Devices, then the device IDs
// devices creates into topology.Interfaces.
func cmdDevices(ctx context.Context, c *turbobulk.Client, cfg topology.Config) error {
	fmt.Println(cfg.Summary())
	fmt.Println("Fetching reference data...")

	siteResp, err := c.RESTGet(ctx, "/api/dcim/sites/", url.Values{"slug": {cfg.Prefix + "-datacenter"}})
	if err != nil {
		return err
	}
	siteResults, _ := siteResp["results"].([]any)
	if len(siteResults) == 0 {
		return &turbobulk.ValidationError{Msg: "turbobulk: site not found. Run 'setup' first."}
	}
	siteRow, _ := siteResults[0].(map[string]any)
	siteID, ok := runner.IntField(siteRow, "id")
	if !ok {
		return &turbobulk.ValidationError{Msg: "turbobulk: site response has no numeric id"}
	}

	dtRows, err := c.RESTGetAll(ctx, "/api/dcim/device-types/", url.Values{"slug__startswith": {cfg.Prefix}})
	if err != nil {
		return err
	}
	deviceTypeIDs := idsByKey(dtRows, "slug")
	fmt.Printf("  Found %d device types\n", len(deviceTypeIDs))

	roleRows, err := c.RESTGetAll(ctx, "/api/dcim/device-roles/", url.Values{"slug__startswith": {cfg.Prefix}})
	if err != nil {
		return err
	}
	deviceRoleIDs := idsByKey(roleRows, "slug")
	fmt.Printf("  Found %d device roles\n", len(deviceRoleIDs))

	fmt.Printf("\nGenerating %s devices...\n", comma(cfg.TotalDevices()))
	deviceData := cfg.Devices(siteID, deviceTypeIDs, deviceRoleIDs)

	devicePath := runner.TempPath("gpu_dc_devices.parquet")
	if err := parquetutil.Create(deviceData, devicePath); err != nil {
		return err
	}

	fmt.Println("Loading devices...")
	start := time.Now()
	result, err := c.Load(ctx, "dcim.device", devicePath, turbobulk.WithMode("insert"))
	if err != nil {
		return err
	}
	duration := time.Since(start)
	rows := rowsAffected(result)
	fmt.Printf("  Loaded %s devices in %.1fs (%.0f devices/sec)\n", comma(rows), duration.Seconds(), perSecond(rows, duration))

	// Device IDs for interface generation.
	fmt.Println("\nFetching device IDs...")
	deviceRows, err := c.RESTGetAll(ctx, "/api/dcim/devices/", url.Values{"name__startswith": {cfg.Prefix}})
	if err != nil {
		return err
	}
	deviceIDMap := idsByKey(deviceRows, "name")
	fmt.Printf("  Found %s devices\n", comma(len(deviceIDMap)))

	// Interfaces.
	fmt.Println("\nGenerating interfaces...")
	interfaceData := cfg.Interfaces(deviceIDMap)
	totalInterfaces := len(interfaceData["device_id"])
	fmt.Printf("  Generated %s interfaces\n", comma(totalInterfaces))

	interfacePath := runner.TempPath("gpu_dc_interfaces.parquet")
	if err := parquetutil.Create(interfaceData, interfacePath); err != nil {
		return err
	}

	fmt.Println("Loading interfaces...")
	start = time.Now()
	result, err = c.Load(ctx, "dcim.interface", interfacePath, turbobulk.WithMode("insert"))
	if err != nil {
		return err
	}
	duration = time.Since(start)
	rows = rowsAffected(result)
	fmt.Printf("  Loaded %s interfaces in %.1fs (%.0f interfaces/sec)\n", comma(rows), duration.Seconds(), perSecond(rows, duration))

	fmt.Println("\nDevices and interfaces created!")
	return nil
}

// cmdPush generates and loads the cable design: the three-phase cable
// process (load cables, export to learn their IDs, load terminations) that
// example 05 also uses, but at the full topology's scale.
func cmdPush(ctx context.Context, c *turbobulk.Client, cfg topology.Config) error {
	fmt.Println(cfg.Summary())
	fmt.Println("Fetching interfaces...")

	ifaceRows, err := c.RESTGetAll(ctx, "/api/dcim/interfaces/", url.Values{"device__name__startswith": {cfg.Prefix}})
	if err != nil {
		return err
	}
	interfaceMap := interfaceIDMap(ifaceRows)
	fmt.Printf("  Found %s interfaces\n", comma(len(interfaceMap)))

	if len(interfaceMap) == 0 {
		fmt.Println("No interfaces found. Run 'devices' first.")
		return nil
	}

	ctID, err := c.ContentTypeID(ctx, "dcim", "interface")
	if err != nil {
		return err
	}
	fmt.Printf("  Interface ContentType ID: %d\n", ctID)

	fmt.Println("\nGenerating cables...")
	cables, terminations, err := cfg.Cables(interfaceMap, ctID)
	if err != nil {
		return err
	}
	fmt.Printf("  Generated %s cables\n", comma(len(cables["label"])))
	fmt.Printf("  Generated %s termination records\n", comma(len(terminations["cable_id"])))

	// A cable whose interfaces are missing from NetBox loads with no
	// terminations and shows as unconnected. Refuse the push while nothing
	// has been written yet.
	if err := topology.CheckTerminationCoverage(cables, terminations); err != nil {
		return fmt.Errorf("%w; run 'devices' to create the missing interfaces, then retry", err)
	}

	// Load cables.
	fmt.Println("\nLoading cables...")
	cablesPath := runner.TempPath("gpu_dc_cables.parquet")
	if err := parquetutil.Create(cables, cablesPath); err != nil {
		return err
	}

	start := time.Now()
	result, err := c.Load(ctx, "dcim.cable", cablesPath, turbobulk.WithMode("insert"))
	if err != nil {
		return err
	}
	duration := time.Since(start)
	rows := rowsAffected(result)
	fmt.Printf("  Loaded %s cables in %.1fs (%.0f cables/sec)\n", comma(rows), duration.Seconds(), perSecond(rows, duration))

	if err := checkLoadedRows("cable", len(cables["label"]), result); err != nil {
		return err
	}

	// Learn the cable IDs the server assigned. WithForceRefresh bypasses the
	// export cache: without it, a cached export of dcim.cable from an
	// earlier run (or an earlier stage of this one) could hand back
	// pre-load, stale, or incomplete data, and every termination built from
	// it would point at the wrong cable, or none.
	fmt.Println("\nFetching cable IDs...")
	exportResult, err := c.Export(ctx, "dcim.cable",
		turbobulk.WithFilters(map[string]any{"label__startswith": cfg.Prefix}),
		turbobulk.WithFields("id", "label"),
		turbobulk.WithOutputPath(runner.TempPath("gpu_dc_cables_export.parquet")),
		turbobulk.WithFormat("parquet"),
		turbobulk.WithForceRefresh(),
		turbobulk.WithProgress(nil), // verbose=False in the Python original.
	)
	if err != nil {
		return err
	}
	cableExport, err := parquetutil.Read(exportResult.Path)
	if err != nil {
		return err
	}
	labelToID := labelIDMap(cableExport)
	fmt.Printf("  Retrieved %s cable IDs\n", comma(len(labelToID)))

	// A cable missing from the export gets no ID, and
	// UpdateTerminationsWithCableIDs drops its termination rows. The cable
	// is already in NetBox at this point, so say so plainly.
	if err := checkCableIDCoverage(cables["label"], labelToID); err != nil {
		return fmt.Errorf("%w; the cables are loaded but their terminations are not, "+
			"so re-run 'push' or 'delete' the batch", err)
	}

	// Update terminations with cable IDs.
	fmt.Println("\nUpdating terminations with cable IDs...")
	updatedTerminations := topology.UpdateTerminationsWithCableIDs(terminations, labelToID)
	fmt.Printf("  Prepared %s termination records\n", comma(len(updatedTerminations["cable_id"])))

	// Load terminations.
	fmt.Println("\nLoading cable terminations...")
	termsPath := runner.TempPath("gpu_dc_terminations.parquet")
	if err := parquetutil.Create(updatedTerminations, termsPath); err != nil {
		return err
	}

	start = time.Now()
	result, err = c.Load(ctx, "dcim.cabletermination", termsPath, turbobulk.WithMode("insert"))
	if err != nil {
		return err
	}
	duration = time.Since(start)
	rows = rowsAffected(result)
	fmt.Printf("  Loaded %s terminations in %.1fs (%.0f terminations/sec)\n", comma(rows), duration.Seconds(), perSecond(rows, duration))

	if err := checkLoadedRows("cable termination", len(updatedTerminations["cable_id"]), result); err != nil {
		return err
	}

	fmt.Println()
	runner.Section(os.Stdout, "CABLE DESIGN PUSHED!")
	fmt.Printf("Cables:       %s\n", comma(len(cables["label"])))
	fmt.Printf("Terminations: %s (2 per cable)\n", comma(len(updatedTerminations["cable_id"])))
	fmt.Printf("\nView cables at: %s/dcim/cables/?label__startswith=%s\n", c.BaseURL, cfg.Prefix)
	return nil
}

// cmdStatus reports the current cable count against the topology's
// estimate, without printing the full topology summary (the Python original
// omits it here too).
func cmdStatus(ctx context.Context, c *turbobulk.Client, cfg topology.Config) error {
	resp, err := c.RESTGet(ctx, "/api/dcim/cables/", url.Values{
		"label__startswith": {cfg.Prefix},
		"limit":             {"1"},
	})
	if err != nil {
		return err
	}
	current, _ := runner.IntField(resp, "count")

	fmt.Printf("\nCable Design Status: %s\n", cfg.Prefix)
	fmt.Println(strings.Repeat("=", 40))
	fmt.Printf("Current cables:  %s\n", comma(current))
	fmt.Printf("Target cables:   %s\n", comma(cfg.EstimatedCables()))

	switch {
	case current == 0:
		fmt.Println("\nNo cables found. Run 'push' to create cables.")
	case current < cfg.EstimatedCables():
		fmt.Printf("\nMissing %s cables.\n", comma(cfg.EstimatedCables()-current))
	default:
		fmt.Println("\nCable design complete!")
	}
	return nil
}

// cmdDelete removes every cable matching the prefix, and the cable
// terminations that reference them (terminations must go first: they hold
// the FK to cable).
func cmdDelete(ctx context.Context, c *turbobulk.Client, cfg topology.Config) error {
	fmt.Printf("Fetching cables with prefix '%s'...\n", cfg.Prefix)
	cableIDs, err := exportIDs(ctx, c, "dcim.cable",
		map[string]any{"label__startswith": cfg.Prefix},
		runner.TempPath("gpu_dc_delete_cables.parquet"))
	if err != nil {
		return err
	}
	if len(cableIDs) == 0 {
		fmt.Println("No cables found to delete.")
		return nil
	}
	fmt.Printf("Found %s cables to delete\n", comma(len(cableIDs)))

	// Cable terminations first: they reference cables via FK.
	fmt.Println("\nFetching cable terminations...")
	termIDs, err := exportIDs(ctx, c, "dcim.cabletermination",
		map[string]any{"cable_id__in": cableIDs},
		runner.TempPath("gpu_dc_delete_terminations.parquet"))
	if err != nil {
		return err
	}

	if len(termIDs) > 0 {
		fmt.Printf("Found %s terminations to delete\n", comma(len(termIDs)))
		termDeletePath := runner.TempPath("gpu_dc_delete_term_ids.parquet")
		if err := parquetutil.CreatePK(termIDs, termDeletePath); err != nil {
			return err
		}

		fmt.Println("Deleting terminations...")
		start := time.Now()
		result, err := c.Delete(ctx, "dcim.cabletermination", termDeletePath)
		if err != nil {
			return err
		}
		duration := time.Since(start)
		fmt.Printf("  Deleted %s terminations in %.1fs\n", comma(rowsAffected(result)), duration.Seconds())
	}

	deletePath := runner.TempPath("gpu_dc_delete_ids.parquet")
	if err := parquetutil.CreatePK(cableIDs, deletePath); err != nil {
		return err
	}

	fmt.Println("\nDeleting cables...")
	start := time.Now()
	result, err := c.Delete(ctx, "dcim.cable", deletePath)
	if err != nil {
		return err
	}
	duration := time.Since(start)
	fmt.Printf("  Deleted %s cables in %.1fs\n", comma(rowsAffected(result)), duration.Seconds())

	fmt.Println("\nCables deleted. Ready for new design push.")
	return nil
}

// cmdTeardown removes everything cmdDelete removes, then interfaces, then
// devices, leaving the site, device types, roles, and manufacturer in place
// for reuse. A failure in the cable-deletion step is reported and swallowed
// rather than aborting the rest of teardown, matching the Python original's
// bare except around that step.
func cmdTeardown(ctx context.Context, c *turbobulk.Client, cfg topology.Config) error {
	fmt.Printf("Tearing down topology: %s\n", cfg.Prefix)

	fmt.Println("\n1. Deleting cables...")
	if err := cmdDelete(ctx, c, cfg); err != nil {
		fmt.Printf("   Error: %v\n", err)
	}

	fmt.Println("\n2. Deleting interfaces...")
	ifaceIDs, err := exportIDs(ctx, c, "dcim.interface",
		map[string]any{"device__name__startswith": cfg.Prefix},
		runner.TempPath("gpu_dc_delete_interfaces.parquet"))
	if err != nil {
		return err
	}
	if len(ifaceIDs) > 0 {
		path := runner.TempPath("gpu_dc_delete_iface_ids.parquet")
		if err := parquetutil.CreatePK(ifaceIDs, path); err != nil {
			return err
		}
		result, err := c.Delete(ctx, "dcim.interface", path, turbobulk.WithProgress(nil))
		if err != nil {
			return err
		}
		fmt.Printf("   Deleted %s interfaces\n", comma(rowsAffected(result)))
	} else {
		fmt.Println("   No interfaces to delete")
	}

	fmt.Println("\n3. Deleting devices...")
	deviceIDs, err := exportIDs(ctx, c, "dcim.device",
		map[string]any{"name__startswith": cfg.Prefix},
		runner.TempPath("gpu_dc_delete_devices.parquet"))
	if err != nil {
		return err
	}
	if len(deviceIDs) > 0 {
		path := runner.TempPath("gpu_dc_delete_device_ids.parquet")
		if err := parquetutil.CreatePK(deviceIDs, path); err != nil {
			return err
		}
		result, err := c.Delete(ctx, "dcim.device", path, turbobulk.WithProgress(nil))
		if err != nil {
			return err
		}
		fmt.Printf("   Deleted %s devices\n", comma(rowsAffected(result)))
	} else {
		fmt.Println("   No devices to delete")
	}

	fmt.Println("\n4. Keeping infrastructure (site, device types, roles) for reuse")
	fmt.Println("   To remove those, delete manually via NetBox UI")

	fmt.Println("\nTeardown complete!")
	return nil
}

// idsByKey builds a map from each row's string-valued keyField to its
// integer id, from REST list results. This is the ID-harvest pattern
// repeated at the device-type, device-role, and device stages: fetch
// reference rows filtered by prefix (via RESTGetAll, as the Python original
// does for these), then map a natural key — always a flat field here, "slug"
// or "name" — to the ID the next stage needs for its FK.
func idsByKey(rows []map[string]any, keyField string) map[string]int {
	out := make(map[string]int, len(rows))
	for _, r := range rows {
		key, _ := r[keyField].(string)
		id, ok := runner.IntField(r, "id")
		if key == "" || !ok {
			continue
		}
		out[key] = id
	}
	return out
}

// interfaceIDMap builds "device_name:interface_name" -> interface ID from
// the nested objects RESTGetAll returns for /api/dcim/interfaces/. NetBox's
// interface list endpoint nests the parent device (with its name) inside
// each row, so the join topology.Cables needs is immediate: no separate
// device-ID-to-name inversion is required here, unlike an export limited to
// flat fields such as id and device_id.
func interfaceIDMap(rows []map[string]any) map[string]int {
	out := make(map[string]int, len(rows))
	for _, r := range rows {
		device, _ := r["device"].(map[string]any)
		deviceName, _ := device["name"].(string)
		ifaceName, _ := r["name"].(string)
		if deviceName == "" || ifaceName == "" {
			continue
		}
		id, ok := runner.IntField(r, "id")
		if !ok {
			continue
		}
		out[deviceName+":"+ifaceName] = id
	}
	return out
}

// exportIDs exports model's "id" column, filtered by filters, and returns
// the matching IDs. It is how cmdDelete and cmdTeardown learn which rows to
// remove. WithForceRefresh bypasses the export cache: without it, a cached
// export from an earlier run, or an earlier stage of this one, could hand
// back stale or incomplete IDs.
//
// The Python original's delete and teardown commands pass their export's
// whole result dict to read_parquet instead of the result's 'path' field
// (dropping the ['path'] index cmd_push correctly uses) — a bug in the
// public source that this port does not reproduce; see result.Path below.
func exportIDs(ctx context.Context, c *turbobulk.Client, model string, filters map[string]any, outputPath string) ([]int, error) {
	result, err := c.Export(ctx, model,
		turbobulk.WithFilters(filters),
		turbobulk.WithFields("id"),
		turbobulk.WithOutputPath(outputPath),
		turbobulk.WithFormat("parquet"),
		turbobulk.WithForceRefresh(),
		turbobulk.WithProgress(nil), // verbose=False in the Python original.
	)
	if err != nil {
		return nil, err
	}
	cols, err := parquetutil.Read(result.Path)
	if err != nil {
		return nil, err
	}
	ids := make([]int, 0, len(cols["id"]))
	for _, v := range cols["id"] {
		if id, ok := parquetInt(v); ok {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// labelIDMap builds a cable label -> ID map from a Parquet export's
// column-oriented "label" and "id" columns, the shape cmdPush uses to learn
// the cable IDs the server assigned after loading cables.
func labelIDMap(cols map[string][]any) map[string]int {
	labels, ids := cols["label"], cols["id"]
	out := make(map[string]int, len(labels))
	for i, labelAny := range labels {
		if i >= len(ids) {
			break
		}
		label, ok := labelAny.(string)
		if !ok || label == "" {
			continue
		}
		id, ok := parquetInt(ids[i])
		if !ok {
			continue
		}
		out[label] = id
	}
	return out
}

// parquetInt converts a value read back from a Parquet file to an int.
// parquetutil.Read decodes integer columns as int64 (never float64, unlike
// JSON), but float64 is accepted too for defensiveness against a column
// written with a different numeric type.
func parquetInt(v any) (int, bool) {
	switch n := v.(type) {
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	default:
		return 0, false
	}
}

// isUniqueViolation reports whether err is a *turbobulk.JobFailedError whose
// message mentions a unique-constraint violation, the signal cmdSetup uses
// to treat "this object already exists from a previous run" as success
// rather than failure — matching the Python original's
// `except JobFailedError as e: if 'unique' in str(e).lower(): ... else: raise`.
func isUniqueViolation(err error) bool {
	var jf *turbobulk.JobFailedError
	return errors.As(err, &jf) && strings.Contains(strings.ToLower(jf.Error()), "unique")
}

// rowsAffected reports how many rows a job affected, defaulting to 0 when
// the job result carries no data payload — matching the Python original's
// `result.get('data', {}).get('rows_affected', 0)`, rather than the "N/A"
// string fallback examples 01-04's generic "Rows:" summary line uses.
// checkLoadedRows reports a load that wrote fewer rows than it submitted.
//
// A completed job need not carry a data block, and an absent row count must
// not be read as a load that wrote nothing, so an unreported count is left
// unchecked rather than treated as zero.
func checkLoadedRows(objectType string, submitted int, result *turbobulk.JobResult) error {
	if result.Data == nil {
		return nil // Nothing to compare against.
	}
	if loaded := result.Data.RowsAffected; loaded < submitted {
		return fmt.Errorf("submitted %s %s rows but NetBox reported %s written: %s missing",
			comma(submitted), objectType, comma(loaded), comma(submitted-loaded))
	}
	return nil
}

// checkCableIDCoverage reports cable labels that came back from the export
// with no ID. Terminations for those cables cannot be built.
func checkCableIDCoverage(labels []any, labelToID map[string]int) error {
	var missing int
	var examples []string
	for _, labelAny := range labels {
		label, _ := labelAny.(string)
		if _, ok := labelToID[label]; ok {
			continue
		}
		missing++
		if len(examples) < 3 {
			examples = append(examples, label)
		}
	}
	if missing == 0 {
		return nil
	}
	return fmt.Errorf("%s of %s loaded cables came back from the export with no ID (e.g. %s)",
		comma(missing), comma(len(labels)), strings.Join(examples, ", "))
}

func rowsAffected(result *turbobulk.JobResult) int {
	if result.Data == nil {
		return 0
	}
	return result.Data.RowsAffected
}

// perSecond computes rows/duration the way the Python original's
// `rows/duration` division does. Duration is measured in wall-clock time
// around the whole Load call (including the poll wait), matching the
// Python's `time.time()` bracketing rather than the server-reported
// DurationSeconds.
func perSecond(rows int, d time.Duration) float64 {
	return float64(rows) / d.Seconds()
}

// comma formats n with thousands separators, e.g. 34816 -> "34,816",
// matching Python's f"{n:,}" format spec used throughout the source. This
// duplicates topology's own private comma helper, which is not exported.
func comma(n int) string {
	neg := n < 0
	if neg {
		n = -n
	}
	s := strconv.Itoa(n)

	var parts []string
	for len(s) > 3 {
		parts = append([]string{s[len(s)-3:]}, parts...)
		s = s[:len(s)-3]
	}
	parts = append([]string{s}, parts...)

	result := strings.Join(parts, ",")
	if neg {
		result = "-" + result
	}
	return result
}
