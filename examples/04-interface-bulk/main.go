// Example 04: TurboBulk Interface Bulk Operations
//
// This example demonstrates:
//   - Dependency order: devices must exist before interfaces
//   - Bulk creating interfaces for existing devices
//   - Different interface types (1G, 10G, 25G, 100G, 400G)
//   - Generating interfaces per device
//
// Usage:
//
//	go run ./04-interface-bulk --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and run without flags.
//
// Prerequisites:
//   - Devices must exist in NetBox
//   - API token with dcim.add_interface permission
//
// This example takes flags with no equivalent in the shared runner.Flags
// (--device-prefix, --device-limit, --interfaces-per-device,
// --interface-type), so it registers its own FlagSet rather than calling
// runner.Parse, the same choice example 03 made.
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/netboxlabs/turbobulk"
	"github.com/netboxlabs/turbobulk/examples/internal/jsonlutil"
	"github.com/netboxlabs/turbobulk/examples/internal/runner"
)

// interfaceTypes mirrors INTERFACE_TYPES: common interface type choices per
// device role, each entry a (type, name-prefix) pair.
var interfaceTypes = map[string][][2]string{
	"server": {
		{"1000base-t", "eth"},      // 1GbE copper
		{"10gbase-t", "eth"},       // 10GbE copper
		{"25gbase-x-sfp28", "eth"}, // 25GbE SFP28
	},
	"switch": {
		{"10gbase-x-sfpp", "eth"},    // 10GbE SFP+
		{"25gbase-x-sfp28", "eth"},   // 25GbE SFP28
		{"100gbase-x-qsfp28", "eth"}, // 100GbE QSFP28
		{"400gbase-x-qsfpdd", "eth"}, // 400GbE QSFP-DD
	},
	"gpu_server": {
		{"100gbase-x-qsfp28", "eth"}, // 100GbE QSFP28
		{"400gbase-x-qsfpdd", "eth"}, // 400GbE QSFP-DD
		{"800gbase-x-osfp", "eth"},   // 800GbE OSFP
	},
}

func main() {
	fs := flag.NewFlagSet("interface-bulk", flag.ExitOnError)
	nbURL := fs.String("url", "", "NetBox URL (or set NETBOX_URL)")
	token := fs.String("token", "", "API token (or set NETBOX_TOKEN)")
	devicePrefix := fs.String("device-prefix", "", "Only add interfaces to devices with this name prefix")
	deviceLimit := fs.Int("device-limit", 100, "Max devices to process")
	interfacesPerDevice := fs.Int("interfaces-per-device", 8, "Interfaces per device")
	interfaceType := fs.String("interface-type", "server", "Interface type profile: server, switch, or gpu_server")
	// Parse cannot fail: ExitOnError terminates the process on a bad flag.
	_ = fs.Parse(os.Args[1:])

	c, err := runner.Client(runner.Flags{URL: *nbURL, Token: *token})
	if err != nil {
		runner.Fatal(err)
	}
	ctx := context.Background()
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	if err := run(ctx, c, *devicePrefix, *deviceLimit, *interfacesPerDevice, *interfaceType); err != nil {
		runner.Fatal(err)
	}
}

func run(ctx context.Context, c *turbobulk.Client, devicePrefix string, deviceLimit, interfacesPerDevice int, interfaceType string) error {
	// Step 1: Get devices.
	fmt.Printf("\nFetching devices...\n")
	devices, err := getDevices(ctx, c, devicePrefix, deviceLimit)
	if err != nil {
		return err
	}

	if len(devices) == 0 {
		fmt.Println("No devices found. Create devices first using 02-device-inventory")
		fmt.Println("Or specify a different --device-prefix")
		return nil
	}
	fmt.Printf("Found %d devices\n", len(devices))

	// Step 2: Generate interfaces.
	fmt.Printf("\nGenerating %d interfaces per device...\n", interfacesPerDevice)
	var allInterfaces []map[string]any
	for _, device := range devices {
		deviceID, _ := intField(device, "id")
		deviceName, _ := device["name"].(string)
		allInterfaces = append(allInterfaces, generateInterfacesForDevice(deviceID, deviceName, interfacesPerDevice, interfaceType)...)
	}

	totalInterfaces := len(allInterfaces)
	fmt.Printf("Generated %d interfaces\n", totalInterfaces)

	// Step 3: Create JSONL file (gzipped). The Python original wrote Parquet;
	// TurboBulk accepts JSONL just as well and every other Go example uses it.
	jsonlPath := runner.TempPath("interfaces_bulk.jsonl.gz")
	if err := jsonlutil.Create(allInterfaces, jsonlPath, true); err != nil {
		return err
	}
	fmt.Printf("Created JSONL file: %s\n", jsonlPath)

	// Step 4: Submit bulk load job.
	fmt.Printf("\nSubmitting bulk insert job...\n")
	result, err := c.Load(ctx, "dcim.interface", jsonlPath)
	if err != nil {
		return err
	}

	// Summary.
	rule := strings.Repeat("=", 50)
	fmt.Printf("\n%s\n", rule)
	fmt.Println("SUCCESS!")
	fmt.Println(rule)
	fmt.Printf("Status:       %s\n", result.Status)
	fmt.Printf("Rows:         %s\n", rowsAffected(result))
	fmt.Printf("Duration:     %ss\n", durationSeconds(result))

	if throughput, ok := interfacesPerSecond(result); ok {
		fmt.Printf("Throughput:   %.0f interfaces/sec\n", throughput)
	}

	firstDeviceID, _ := intField(devices[0], "id")
	fmt.Printf("\nView interfaces at: %s/dcim/devices/%d/interfaces/\n", c.BaseURL, firstDeviceID)
	return nil
}

// getDevices fetches devices from NetBox, optionally filtered to those whose
// name begins with filterPrefix.
//
// limit is forwarded as a "limit" query parameter exactly as the Python
// original does, but it has no effect: RESTGetAll (like the Python client's
// rest_get_all) unconditionally sets its own page-size limit of 1000 and
// paginates through every page regardless, silently overriding whatever
// value is passed here. This is a latent quirk of the underlying client, not
// something introduced by this port; --device-limit is preserved as a flag
// because the Python CLI has it, even though neither implementation actually
// caps the result set.
func getDevices(ctx context.Context, c *turbobulk.Client, filterPrefix string, limit int) ([]map[string]any, error) {
	params := url.Values{}
	if filterPrefix != "" {
		params.Set("name__startswith", filterPrefix)
	}
	if limit != 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	return c.RESTGetAll(ctx, "/api/dcim/devices/", params)
}

// generateInterfacesForDevice generates interface records for a single
// device, returning one row per interface with FK columns already named for
// Load (device_id, not device).
func generateInterfacesForDevice(deviceID int, deviceName string, numInterfaces int, interfaceType string) []map[string]any {
	types, ok := interfaceTypes[interfaceType]
	if !ok {
		types = interfaceTypes["server"]
	}

	interfaces := make([]map[string]any, 0, numInterfaces)
	for i := 1; i <= numInterfaces; i++ {
		choice := types[rand.IntN(len(types))]
		ifaceType, prefix := choice[0], choice[1]
		interfaces = append(interfaces, map[string]any{
			"device_id":   deviceID, // FK uses DB column name with _id suffix.
			"name":        fmt.Sprintf("%s%d", prefix, i),
			"type":        ifaceType,
			"enabled":     true,
			"description": fmt.Sprintf("Interface %d on %s", i, deviceName),
		})
	}
	return interfaces
}

// intField reads a numeric field from a decoded REST object. JSON numbers
// decode to float64, so a direct int assertion would always fail.
func intField(m map[string]any, key string) (int, bool) {
	v, ok := m[key].(float64)
	if !ok {
		return 0, false
	}
	return int(v), true
}

// rowsAffected reports how many rows a job affected, or "N/A" if the job
// result carries no data payload, matching the Python examples' dict.get
// fallback.
func rowsAffected(result *turbobulk.JobResult) string {
	if result.Data == nil {
		return "N/A"
	}
	return strconv.Itoa(result.Data.RowsAffected)
}

// durationSeconds formats a job's duration, or "N/A" if the server did not
// report one.
func durationSeconds(result *turbobulk.JobResult) string {
	if result.DurationSeconds == nil {
		return "N/A"
	}
	return fmt.Sprintf("%g", *result.DurationSeconds)
}

// interfacesPerSecond computes rows/duration the way the Python original
// does: rows defaults to 0 and duration defaults to 1 when either is absent
// from the result, and the throughput line is omitted entirely when duration
// is not positive.
func interfacesPerSecond(result *turbobulk.JobResult) (float64, bool) {
	rows := 0
	if result.Data != nil {
		rows = result.Data.RowsAffected
	}
	duration := 1.0
	if result.DurationSeconds != nil {
		duration = *result.DurationSeconds
	}
	if duration <= 0 {
		return 0, false
	}
	return float64(rows) / duration, true
}
