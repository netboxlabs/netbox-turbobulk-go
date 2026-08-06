// Example 05: TurboBulk Cable Connections
//
// This example demonstrates:
//   - Creating cables between interfaces
//   - Using CableTermination with a generic foreign key (ContentType)
//   - The three-phase cable loading process:
//     1. Load Cable records
//     2. Export to learn the Cable IDs the server assigned
//     3. Load CableTermination records
//
// Usage:
//
//	go run ./05-cable-connections --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
//
// Prerequisites:
//   - Devices with interfaces must exist
//   - API token with dcim.add_cable permission
//
// Like example 03, this takes flags with no equivalent in the shared
// runner.Flags (--device-prefix, --max-cables, --cable-type), so it
// registers its own FlagSet rather than calling runner.Parse.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/netboxlabs/turbobulk"
	"github.com/netboxlabs/turbobulk/examples/internal/jsonlutil"
	"github.com/netboxlabs/turbobulk/examples/internal/runner"
)

func main() {
	fs := flag.NewFlagSet("cable-connections", flag.ExitOnError)
	nbURL := fs.String("url", "", "NetBox URL (or set NETBOX_URL)")
	token := fs.String("token", "", "API token (or set NETBOX_TOKEN)")
	devicePrefix := fs.String("device-prefix", "", "Only cable interfaces on devices with this prefix")
	maxCables := fs.Int("max-cables", 50, "Max cables to create")
	cableType := fs.String("cable-type", "cat6a", "Cable type")
	// Parse cannot fail: ExitOnError terminates the process on a bad flag.
	_ = fs.Parse(os.Args[1:])

	c, err := runner.Client(runner.Flags{URL: *nbURL, Token: *token})
	if err != nil {
		runner.Fatal(err)
	}
	ctx := context.Background()
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	if err := run(ctx, c, *devicePrefix, *maxCables, *cableType); err != nil {
		runner.Fatal(err)
	}
}

func run(ctx context.Context, c *turbobulk.Client, devicePrefix string, maxCables int, cableType string) error {
	// Step 1: Get available interfaces.
	fmt.Printf("\nFetching uncabled interfaces...\n")
	maxInterfaces := maxCables * 2 // Need 2 interfaces per cable.
	interfaces, err := getAvailableInterfaces(ctx, c, devicePrefix, maxInterfaces)
	if err != nil {
		return err
	}

	if len(interfaces) < 2 {
		fmt.Println("Not enough uncabled interfaces found.")
		fmt.Println("Create devices with interfaces first using 04-interface-bulk")
		return nil
	}
	fmt.Printf("Found %d uncabled interfaces\n", len(interfaces))

	// Step 2: Generate pairs.
	if len(interfaces) > maxInterfaces {
		interfaces = interfaces[:maxInterfaces]
	}
	pairs := generateCablePairs(interfaces)
	fmt.Printf("Will create %d cables\n", len(pairs))

	// Show sample.
	if len(pairs) > 0 {
		ifaceA, ifaceB := pairs[0][0], pairs[0][1]
		fmt.Printf("\nSample connection:\n")
		fmt.Printf("  %s:%s <--> %s:%s\n", deviceName(ifaceA), ifaceName(ifaceA), deviceName(ifaceB), ifaceName(ifaceB))
	}

	// Step 3: Create cables and terminations.
	cablesCreated, terminationsCreated, err := createCablesAndTerminations(ctx, c, pairs, cableType, "connected")
	if err != nil {
		return err
	}

	// Summary.
	rule := strings.Repeat("=", 50)
	fmt.Printf("\n%s\n", rule)
	fmt.Println("SUCCESS!")
	fmt.Println(rule)
	fmt.Printf("Cables created:      %d\n", cablesCreated)
	fmt.Printf("Terminations created: %d\n", terminationsCreated)
	fmt.Printf("\nView cables at: %s/dcim/cables/\n", c.BaseURL)
	return nil
}

// getAvailableInterfaces fetches interfaces that can be cabled — not already
// connected — optionally restricted to devices whose name begins with
// devicePrefix.
//
// limit is forwarded as a "limit" query parameter exactly as the Python
// original does, but (as in example 04) it has no effect: RESTGetAll always
// pages in chunks of 1000 and returns everything regardless of this value.
// The actual cap is applied client-side afterward, by slicing interfaces to
// maxInterfaces in run, mirroring the Python's interfaces[:max_interfaces].
func getAvailableInterfaces(ctx context.Context, c *turbobulk.Client, devicePrefix string, limit int) ([]map[string]any, error) {
	params := url.Values{}
	params.Set("limit", strconv.Itoa(limit))
	if devicePrefix != "" {
		params.Set("device__name__startswith", devicePrefix)
	}
	// Not already connected: cable_id is null.
	params.Set("cabled", "false")
	return c.RESTGetAll(ctx, "/api/dcim/interfaces/", params)
}

// generateCablePairs pairs interfaces sequentially (0-1, 2-3, 4-5, ...). A
// trailing unpaired interface, if the count is odd, is dropped.
func generateCablePairs(interfaces []map[string]any) [][2]map[string]any {
	var pairs [][2]map[string]any
	for i := 0; i+1 < len(interfaces); i += 2 {
		pairs = append(pairs, [2]map[string]any{interfaces[i], interfaces[i+1]})
	}
	return pairs
}

// createCablesAndTerminations runs the three-phase cable-creation process:
//  1. Create Cable records with unique labels.
//  2. Export dcim.cable, filtered to those labels, to learn the IDs the
//     server assigned.
//  3. Create CableTermination records linking cables to interfaces.
//
// Returns (cablesCreated, terminationsCreated).
func createCablesAndTerminations(ctx context.Context, c *turbobulk.Client, pairs [][2]map[string]any, cableType, cableStatus string) (int, int, error) {
	if len(pairs) == 0 {
		return 0, 0, nil
	}

	// Get ContentType ID for Interface.
	interfaceCTID, err := c.ContentTypeID(ctx, "dcim", "interface")
	if err != nil {
		return 0, 0, err
	}
	fmt.Printf("Interface ContentType ID: %d\n", interfaceCTID)

	// Phase 1: Create Cable records.
	fmt.Printf("\nPhase 1: Creating %d cables...\n", len(pairs))
	labels := make([]string, len(pairs))
	cableRows := make([]map[string]any, 0, len(pairs))
	for i, pair := range pairs {
		label := cableLabel(pair[0], pair[1])
		labels[i] = label
		cableRows = append(cableRows, map[string]any{
			"type":   cableType,
			"status": cableStatus,
			"label":  label,
			"color":  "0000ff", // Blue.
		})
	}

	cablesPath := runner.TempPath("cables.jsonl.gz")
	if err := jsonlutil.Create(cableRows, cablesPath, true); err != nil {
		return 0, 0, err
	}

	// Cable models have cross-field validation (e.g. the two termination
	// types must be compatible) that the default "auto" validation mode
	// skips, so this load asks for "full" validation explicitly.
	loadResult, err := c.Load(ctx, "dcim.cable", cablesPath, turbobulk.WithValidationMode("full"))
	if err != nil {
		return 0, 0, err
	}

	cablesCreated := dataRowsAffected(loadResult)
	fmt.Printf("Created %d cables\n", cablesCreated)

	// Phase 2: Get cable IDs by exporting.
	fmt.Println("\nPhase 2: Retrieving cable IDs...")

	// WithForceRefresh bypasses the export cache. Without it, a cache
	// populated by an earlier, unrelated export of dcim.cable could satisfy
	// this request with pre-Phase-1 data, handing back an incomplete or
	// stale label-to-ID map — and every termination built from it would
	// point at the wrong cable, or none. The cables just inserted must be
	// visible in this export's result, so the cache is bypassed rather than
	// trusted.
	exportResult, err := c.Export(ctx, "dcim.cable",
		turbobulk.WithFilters(map[string]any{"label__startswith": "cable-"}),
		turbobulk.WithFields("id", "label"),
		turbobulk.WithOutputPath(runner.TempPath("cables_export.jsonl.gz")),
		turbobulk.WithForceRefresh(),
		turbobulk.WithProgress(nil), // verbose=False in the Python original.
	)
	if err != nil {
		return cablesCreated, 0, err
	}

	exportedCables, err := jsonlutil.Read(exportResult.Path)
	if err != nil {
		return cablesCreated, 0, err
	}
	labelToID := make(map[string]int, len(exportedCables))
	for _, row := range exportedCables {
		label, _ := row["label"].(string)
		id, ok := intField(row, "id")
		if label == "" || !ok {
			continue
		}
		labelToID[label] = id
	}
	fmt.Printf("Retrieved %d cable IDs\n", len(labelToID))

	// Phase 3: Create CableTermination records.
	fmt.Println("\nPhase 3: Creating cable terminations...")
	terminationRows := make([]map[string]any, 0, len(pairs)*2)
	for i, pair := range pairs {
		ifaceA, ifaceB := pair[0], pair[1]
		label := labels[i]
		cableID, ok := labelToID[label]
		if !ok {
			fmt.Printf("  Warning: No cable ID for %s\n", label)
			continue
		}

		ifaceAID, _ := intField(ifaceA, "id")
		ifaceBID, _ := intField(ifaceB, "id")

		// A-side termination.
		terminationRows = append(terminationRows, map[string]any{
			"cable_id":            cableID, // FK uses DB column name with _id suffix.
			"cable_end":           "A",
			"termination_type_id": interfaceCTID, // FK to ContentType.
			"termination_id":      ifaceAID,      // ID of the terminated object.
		})
		// B-side termination.
		terminationRows = append(terminationRows, map[string]any{
			"cable_id":            cableID,
			"cable_end":           "B",
			"termination_type_id": interfaceCTID,
			"termination_id":      ifaceBID,
		})
	}

	terminationsPath := runner.TempPath("cable_terminations.jsonl.gz")
	if err := jsonlutil.Create(terminationRows, terminationsPath, true); err != nil {
		return cablesCreated, 0, err
	}

	termResult, err := c.Load(ctx, "dcim.cabletermination", terminationsPath)
	if err != nil {
		return cablesCreated, 0, err
	}

	terminationsCreated := dataRowsAffected(termResult)
	fmt.Printf("Created %d cable terminations\n", terminationsCreated)

	return cablesCreated, terminationsCreated, nil
}

// cableLabel builds the unique label used to correlate a Cable record, once
// loaded, back to the interface pair it connects.
func cableLabel(ifaceA, ifaceB map[string]any) string {
	return fmt.Sprintf("cable-%s-%s-%s-%s", deviceName(ifaceA), ifaceName(ifaceA), deviceName(ifaceB), ifaceName(ifaceB))
}

// deviceName reads the nested device name off an interface REST object, as
// returned by the interfaces list endpoint.
func deviceName(iface map[string]any) string {
	device, _ := iface["device"].(map[string]any)
	name, _ := device["name"].(string)
	return name
}

// ifaceName reads the name field off an interface REST object.
func ifaceName(iface map[string]any) string {
	name, _ := iface["name"].(string)
	return name
}

// intField reads a numeric field from a decoded row. JSON numbers decode to
// float64, so a direct int assertion would always fail.
func intField(m map[string]any, key string) (int, bool) {
	v, ok := m[key].(float64)
	if !ok {
		return 0, false
	}
	return int(v), true
}

// dataRowsAffected reports how many rows a job affected, defaulting to 0
// when the job result carries no data payload — matching the Python
// original's dict.get(..., 0) default for this example, rather than the
// "N/A" string fallback the other examples use for their generic "Rows:"
// summary line.
func dataRowsAffected(result *turbobulk.JobResult) int {
	if result.Data == nil {
		return 0
	}
	return result.Data.RowsAffected
}
