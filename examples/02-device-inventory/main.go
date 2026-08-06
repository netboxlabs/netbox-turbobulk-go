// Example 02: TurboBulk Device Inventory - Bulk Insert 1000 Devices
//
// This example demonstrates:
//   - FK resolution (looking up site, device_type, role IDs)
//   - Generating device data with realistic attributes
//   - Using tags with bulk operations
//   - Custom field data
//
// Usage:
//
//	go run ./02-device-inventory --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//
// Prerequisites:
//   - At least one Site must exist
//   - At least one DeviceType must exist
//   - At least one DeviceRole must exist
//   - API token with dcim.add_device permission
package main

import (
	"context"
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

func main() {
	f := runner.Parse("inv", os.Args[1:])
	if f.Count == 0 {
		f.Count = 1000
	}

	c, err := runner.Client(f)
	if err != nil {
		runner.Fatal(err)
	}
	ctx := context.Background()
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	if f.Cleanup {
		if err := cleanup(ctx, c, f.Prefix); err != nil {
			runner.Fatal(err)
		}
		return
	}
	if err := run(ctx, c, f); err != nil {
		runner.Fatal(err)
	}
}

func run(ctx context.Context, c *turbobulk.Client, f runner.Flags) error {
	// Step 1: Get reference data for FK resolution.
	ref, err := referenceData(ctx, c)
	if err != nil {
		return err
	}

	// Step 2: Generate device data.
	fmt.Printf("\nGenerating %d devices with prefix '%s'...\n", f.Count, f.Prefix)
	devices := generateDevices(ref, f.Count, f.Prefix)

	// Step 3: Create JSONL file (gzipped).
	jsonlPath := runner.TempPath("devices_inventory.jsonl.gz")
	if err := jsonlutil.Create(devices, jsonlPath, true); err != nil {
		return err
	}
	fmt.Printf("Created JSONL file: %s\n", jsonlPath)

	// Step 4: Submit bulk load job.
	fmt.Printf("\nSubmitting bulk insert job...\n")
	result, err := c.Load(ctx, "dcim.device", jsonlPath)
	if err != nil {
		return err
	}

	// Print summary.
	rule := strings.Repeat("=", 50)
	fmt.Printf("\n%s\n", rule)
	fmt.Println("SUCCESS!")
	fmt.Println(rule)
	fmt.Printf("Status:       %s\n", result.Status)
	fmt.Printf("Rows:         %s\n", rowsAffected(result))
	fmt.Printf("Tags:         %s\n", tagsProcessed(result))
	fmt.Printf("Duration:     %ss\n", durationSeconds(result))
	fmt.Printf("\nView your devices at: %s/dcim/devices/?q=%s\n", c.BaseURL, f.Prefix)
	return nil
}

// refData holds the reference data (sites, device types, roles, tags) used
// for FK resolution, mirroring the Python get_reference_data dict.
type refData struct {
	Sites       []map[string]any
	DeviceTypes []map[string]any
	Roles       []map[string]any
	Tags        []map[string]any
}

// referenceData fetches reference data (sites, device types, roles) for FK
// resolution.
//
// TurboBulk requires integer PKs for foreign keys. This function shows the
// common pattern of exporting reference data first, then mapping source
// data to PKs.
func referenceData(ctx context.Context, c *turbobulk.Client) (*refData, error) {
	fmt.Println("Fetching reference data for FK resolution...")

	sites, err := c.RESTGetAll(ctx, "/api/dcim/sites/", nil)
	if err != nil {
		return nil, err
	}
	if len(sites) == 0 {
		return nil, &turbobulk.ValidationError{Msg: "No sites found. Create at least one site first."}
	}
	fmt.Printf("  Found %d sites\n", len(sites))

	deviceTypes, err := c.RESTGetAll(ctx, "/api/dcim/device-types/", nil)
	if err != nil {
		return nil, err
	}
	if len(deviceTypes) == 0 {
		return nil, &turbobulk.ValidationError{Msg: "No device types found. Create at least one device type first."}
	}
	fmt.Printf("  Found %d device types\n", len(deviceTypes))

	roles, err := c.RESTGetAll(ctx, "/api/dcim/device-roles/", nil)
	if err != nil {
		return nil, err
	}
	if len(roles) == 0 {
		return nil, &turbobulk.ValidationError{Msg: "No device roles found. Create at least one device role first."}
	}
	fmt.Printf("  Found %d device roles\n", len(roles))

	// Tags are optional.
	tags, err := c.RESTGetAll(ctx, "/api/extras/tags/", nil)
	if err != nil {
		return nil, err
	}
	fmt.Printf("  Found %d tags\n", len(tags))

	return &refData{Sites: sites, DeviceTypes: deviceTypes, Roles: roles, Tags: tags}, nil
}

// generateDevices generates device data with resolved FK IDs.
//
// This shows the recommended pattern:
//  1. Get reference data from NetBox
//  2. Build lookup slices (index -> ID)
//  3. Generate data using the IDs
//
// Returns a list of device row maps (row-oriented for JSONL).
func generateDevices(ref *refData, count int, prefix string) []map[string]any {
	siteIDs := ids(ref.Sites)
	deviceTypeIDs := ids(ref.DeviceTypes)
	roleIDs := ids(ref.Roles)
	tagSlugs := slugs(ref.Tags)

	// Status distribution: 80% active, 15% planned, 5% staged.
	statusWeights := make([]string, 0, 100)
	for range 80 {
		statusWeights = append(statusWeights, "active")
	}
	for range 15 {
		statusWeights = append(statusWeights, "planned")
	}
	for range 5 {
		statusWeights = append(statusWeights, "staged")
	}

	devices := make([]map[string]any, 0, count)
	for i := 1; i <= count; i++ {
		device := map[string]any{
			"name":           fmt.Sprintf("%s-%05d", prefix, i),
			"device_type_id": deviceTypeIDs[rand.IntN(len(deviceTypeIDs))], // FK uses _id suffix.
			"role_id":        roleIDs[rand.IntN(len(roleIDs))],
			"site_id":        siteIDs[rand.IntN(len(siteIDs))],
			"status":         statusWeights[rand.IntN(len(statusWeights))],
		}

		// 70% have serial numbers.
		if rand.Float64() < 0.7 {
			device["serial"] = fmt.Sprintf("SN-%s-%06d", strings.ToUpper(prefix), i)
		}

		// 30% have asset tags.
		if rand.Float64() < 0.3 {
			device["asset_tag"] = fmt.Sprintf("ASSET-%s-%06d", strings.ToUpper(prefix), i)
		}

		// Custom fields.
		device["custom_field_data"] = map[string]any{
			"inventory_source": "turbobulk-example",
			"import_batch":     prefix,
		}

		// Tags: 0-3 random tags per device.
		if len(tagSlugs) > 0 {
			maxTags := min(3, len(tagSlugs))
			numTags := rand.IntN(maxTags + 1)
			device["_tags"] = sample(tagSlugs, numTags)
		}

		devices = append(devices, device)
	}

	return devices
}

// ids extracts the "id" field from every row, matching a Python list
// comprehension over REST results. JSON numbers decode to float64, so this
// goes through intField rather than an int type assertion.
func ids(rows []map[string]any) []int {
	out := make([]int, 0, len(rows))
	for _, row := range rows {
		if id, ok := intField(row, "id"); ok {
			out = append(out, id)
		}
	}
	return out
}

// slugs extracts the "slug" field from every row.
func slugs(rows []map[string]any) []string {
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		if slug, ok := row["slug"].(string); ok {
			out = append(out, slug)
		}
	}
	return out
}

// sample returns a random selection of k distinct elements from xs, matching
// random.sample. xs is not modified.
func sample(xs []string, k int) []string {
	shuffled := make([]string, len(xs))
	copy(shuffled, xs)
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	return shuffled[:k]
}

// cleanup deletes every device whose name begins with prefix, undoing what
// run created. The --cleanup flag and this function have no Python
// equivalent: the original example had no way to remove what it created, so
// repeated runs against a live NetBox would accumulate devices.
func cleanup(ctx context.Context, c *turbobulk.Client, prefix string) error {
	devices, err := c.RESTGetAll(ctx, "/api/dcim/devices/", url.Values{"name__startswith": {prefix}})
	if err != nil {
		return err
	}
	if len(devices) == 0 {
		fmt.Println("Nothing to clean up.")
		return nil
	}

	deviceIDs := ids(devices)

	path := runner.TempPath("devices_inventory_cleanup.jsonl.gz")
	if err := jsonlutil.CreatePK(deviceIDs, path, true); err != nil {
		return err
	}

	fmt.Printf("Deleting %d devices matching prefix %q...\n", len(deviceIDs), prefix)
	result, err := c.Delete(ctx, "dcim.device", path)
	if err != nil {
		return err
	}
	fmt.Printf("Deleted %s devices.\n", rowsAffected(result))
	return nil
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

// tagsProcessed reports how many tags a job processed, or "N/A" if the job
// result carries no data payload.
func tagsProcessed(result *turbobulk.JobResult) string {
	if result.Data == nil {
		return "N/A"
	}
	return strconv.Itoa(result.Data.TagsProcessed)
}

// durationSeconds formats a job's duration, or "N/A" if the server did not
// report one.
func durationSeconds(result *turbobulk.JobResult) string {
	if result.DurationSeconds == nil {
		return "N/A"
	}
	return fmt.Sprintf("%g", *result.DurationSeconds)
}
