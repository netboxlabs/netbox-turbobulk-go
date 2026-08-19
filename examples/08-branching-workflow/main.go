// Example 08: TurboBulk + NetBox Branching Workflow
//
// This example demonstrates the complete workflow for using TurboBulk with
// the netbox-branching plugin for branch-aware bulk operations.
//
// Workflow:
//  1. Check if netbox-branching plugin is available
//  2. Create a test branch
//  3. Bulk insert devices to the branch (isolated from main)
//  4. Verify data isolation (devices visible in branch, not in main)
//  5. Bulk upsert to update devices in the branch
//  6. Bulk delete some devices in the branch
//  7. Inspect the branch diff/changes
//  8. (Optional) Merge the branch to main
//  9. Cleanup
//
// Two separate job systems are in play here, and this file is careful not to
// confuse them:
//
//   - TurboBulk's own jobs (Load, Delete), which this file waits for the
//     normal way — the client's built-in polling, driven by GET /api/plugins/
//     turbobulk/jobs/{id}/.
//   - netbox-branching's own asynchronous operations — provisioning a branch
//     and merging one — which live at /api/plugins/branching/branches/... and
//     are not TurboBulk jobs at all. Waiting on them means polling that
//     endpoint directly with c.RESTGet, in waitForBranchReady and the poll
//     loop inside mergeBranch. Nothing here ever calls c.WaitForJob for a
//     branch operation: that would poll the wrong resource and never see the
//     branch change state.
//
// Reading data back out of the branch (verifying isolation, listing what
// changed) goes through NetBox's ordinary REST API with the X-NetBox-Branch
// header set to the branch's schema ID — exactly as the Python original does
// via a direct session GET, and exactly as netbox-branching itself expects.
// This example never calls TurboBulk's own Export: it has no export step at
// all, only load and delete into the branch, so the "branch exports bypass
// the cache" behavior documented for WithForceRefresh does not come up here.
//
// Usage:
//
//	go run ./08-branching-workflow --url https://your-instance.cloud.netboxapp.com --token YOUR_TOKEN
//	go run ./08-branching-workflow --merge --url $URL --token $TOKEN
//	go run ./08-branching-workflow --cleanup --url $URL --token $TOKEN
//
// Or set NETBOX_URL and NETBOX_TOKEN and omit --url/--token.
//
// Requirements:
//   - netbox-branching plugin installed and configured
//   - TurboBulk plugin installed
//
// This example takes --merge, which has no equivalent in the shared
// runner.Flags, so it registers its own FlagSet rather than calling
// runner.Parse, the same choice examples 03, 05, and 06 made.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/jsonlutil"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/runner"
)

// branchName is the netbox-branching branch this example creates, populates,
// and (optionally) merges. prefix names every device it creates, in both
// main and the branch, so cleanup can find them again.
const (
	branchName = "turbobulk-demo"
	prefix     = "tb-branch"
)

func main() {
	fs := flag.NewFlagSet("branching-workflow", flag.ExitOnError)
	nbURL := fs.String("url", "", "NetBox URL (or set NETBOX_URL)")
	token := fs.String("token", "", "API token (or set NETBOX_TOKEN)")
	merge := fs.Bool("merge", false, "Merge the test branch to main at the end")
	cleanupFlag := fs.Bool("cleanup", false, "Clean up test branch and data and exit")
	// Parse cannot fail: ExitOnError terminates the process on a bad flag.
	_ = fs.Parse(os.Args[1:])

	c, err := runner.Client(runner.Flags{URL: *nbURL, Token: *token})
	if err != nil {
		runner.Fatal(err)
	}
	ctx := context.Background()
	fmt.Printf("Connected to: %s\n", c.BaseURL)

	fmt.Println("\nChecking for netbox-branching plugin...")
	if !checkBranchingAvailable(ctx, c) {
		fmt.Println("ERROR: netbox-branching plugin is not installed or not available.")
		fmt.Println("This example requires the netbox-branching plugin.")
		fmt.Println("Install with: pip install netbox-branching")
		os.Exit(1)
	}
	fmt.Println("  [OK] netbox-branching plugin is available")

	if *cleanupFlag {
		if err := cleanup(ctx, c); err != nil {
			runner.Fatal(err)
		}
		return
	}

	if err := run(ctx, c, *merge); err != nil {
		runner.Fatal(err)
	}
}

// run drives the demo workflow: create the branch, load into it, verify
// isolation, upsert, delete, inspect changes, and optionally merge.
func run(ctx context.Context, c *turbobulk.Client, merge bool) error {
	fmt.Println()
	runner.Section(os.Stdout, "TurboBulk + NetBox Branching Workflow Demo")

	branch, err := createBranch(ctx, c, branchName)
	if err != nil {
		return err
	}

	ref, err := getReferenceData(ctx, c)
	if err != nil {
		return err
	}
	fmt.Printf("\nUsing site: %s (ID: %d)\n", ref.SiteName, ref.SiteID)

	deviceNames, err := bulkInsertToBranch(ctx, c, branchName, ref)
	if err != nil {
		return err
	}

	if err := verifyBranchIsolation(ctx, c, branch, deviceNames); err != nil {
		return err
	}

	if err := bulkUpsertInBranch(ctx, c, branch, ref); err != nil {
		return err
	}

	if err := bulkDeleteInBranch(ctx, c, branch); err != nil {
		return err
	}

	if err := showBranchChanges(ctx, c, branch); err != nil {
		return err
	}

	if merge {
		if err := mergeBranch(ctx, c, branchName); err != nil {
			return err
		}

		fmt.Println("\n--- Verifying Merged Data in Main ---")
		mainDevices, err := c.RESTGet(ctx, "/api/dcim/devices/", url.Values{"name__startswith": {prefix}})
		if err != nil {
			return err
		}
		results, _ := mainDevices["results"].([]any)
		fmt.Printf("  Devices now in main: %d\n", len(results))
	} else {
		fmt.Println("\n" + strings.Repeat("-", 60))
		fmt.Println("Branch NOT merged (use --merge to merge)")
		fmt.Println("View branch in NetBox UI or merge manually")
	}

	// Unlike the opening banner, the Python original's closing banner has no
	// trailing rule line, so runner.Section (which always prints rule/title/
	// rule) is not used here.
	fmt.Println()
	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("Demo complete!")
	if !merge {
		fmt.Println("\nTo clean up: go run ./08-branching-workflow --cleanup")
		fmt.Println("To merge branch: go run ./08-branching-workflow --merge")
	}
	return nil
}

// checkBranchingAvailable reports whether the netbox-branching plugin is
// installed and reachable. A 403 means the plugin exists but the token lacks
// permission to list branches, which this example treats as "available" —
// the same as the Python original.
func checkBranchingAvailable(ctx context.Context, c *turbobulk.Client) bool {
	_, err := c.RESTGet(ctx, "/api/plugins/branching/branches/", url.Values{"limit": {"1"}})
	if err == nil {
		return true
	}

	var authErr *turbobulk.AuthError
	if errors.As(err, &authErr) {
		if authErr.StatusCode == http.StatusForbidden {
			fmt.Println("  Note: 403 response - plugin exists but token may lack permissions")
			return true
		}
		fmt.Printf("  Unexpected response: %d\n", authErr.StatusCode)
		return false
	}

	var httpErr *turbobulk.HTTPError
	if errors.As(err, &httpErr) {
		if httpErr.StatusCode == http.StatusNotFound {
			return false
		}
		fmt.Printf("  Unexpected response: %d\n", httpErr.StatusCode)
		return false
	}

	fmt.Printf("  Error checking branching: %v\n", err)
	return false
}

// createBranch returns the named branch, creating it first if it does not
// already exist, and waits for it to reach the "ready" state either way.
func createBranch(ctx context.Context, c *turbobulk.Client, name string) (map[string]any, error) {
	fmt.Printf("\nCreating branch: %s\n", name)

	page, err := c.RESTGet(ctx, "/api/plugins/branching/branches/", url.Values{"name": {name}})
	if err != nil {
		return nil, err
	}
	existing, _ := page["results"].([]any)

	if len(existing) > 0 {
		fmt.Printf("  Branch '%s' already exists\n", name)
		branch, _ := existing[0].(map[string]any)
		if statusValue(branch) != "ready" {
			fmt.Printf("  Warning: Branch status is '%s', waiting for 'ready'...\n", statusValue(branch))
			id, _ := runner.IntField(branch, "id")
			return waitForBranchReady(ctx, c, id, 120*time.Second)
		}
		return branch, nil
	}

	status, body, err := rawRequest(ctx, c, http.MethodPost, "/api/plugins/branching/branches/", nil, map[string]any{
		"name":        name,
		"description": "TurboBulk demo branch - safe to delete",
	}, nil)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, &turbobulk.HTTPError{StatusCode: status, Status: http.StatusText(status), Body: body}
	}
	var branch map[string]any
	if err := json.Unmarshal(body, &branch); err != nil {
		return nil, fmt.Errorf("turbobulk: decoding create-branch response: %w", err)
	}
	id, _ := runner.IntField(branch, "id")
	fmt.Printf("  Created branch ID: %d\n", id)

	return waitForBranchReady(ctx, c, id, 120*time.Second)
}

// waitForBranchReady polls netbox-branching's own branch endpoint — not a
// TurboBulk job — until the branch reaches "ready", fails, or timeout
// elapses. This is netbox-branching's own asynchronous provisioning, a
// different resource from TurboBulk's jobs; c.WaitForJob would poll the
// wrong endpoint and never observe it.
func waitForBranchReady(ctx context.Context, c *turbobulk.Client, branchID int, timeout time.Duration) (map[string]any, error) {
	fmt.Println("  Waiting for branch to be ready...")
	start := time.Now()
	deadline := start.Add(timeout)
	endpoint := fmt.Sprintf("/api/plugins/branching/branches/%d/", branchID)

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		if time.Now().After(deadline) {
			// Formatted as seconds, matching the Python original's
			// f"...within {timeout}s" (timeout is a plain int there); a bare
			// %s on a time.Duration would print "2m0s" instead of "120s".
			return nil, &turbobulk.ValidationError{
				Msg: fmt.Sprintf("turbobulk: branch did not become ready within %ds", int(timeout.Seconds())),
			}
		}

		branch, err := c.RESTGet(ctx, endpoint, nil)
		if err != nil {
			return nil, err
		}

		elapsed := time.Since(start)
		status := statusValue(branch)
		fmt.Printf("  [%.0fs] Branch status: %s\n", elapsed.Seconds(), status)

		switch status {
		case "ready":
			return branch, nil
		case "failed", "reverting":
			// Reports branch["status"] raw, not the extracted status value:
			// the Python original's message interpolates the raw status
			// object too (f"...unexpected status: {status}"), which its own
			// docstring says may be a dict rather than a string on some API
			// versions — cheap to match exactly here since %v handles either
			// shape.
			return nil, &turbobulk.ValidationError{
				Msg: fmt.Sprintf("turbobulk: branch entered unexpected status: %v", branch["status"]),
			}
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

// deleteBranch deletes the named branch, discarding its changes. Deletion
// itself is a synchronous DELETE against netbox-branching's endpoint, not a
// TurboBulk job.
func deleteBranch(ctx context.Context, c *turbobulk.Client, name string) error {
	page, err := c.RESTGet(ctx, "/api/plugins/branching/branches/", url.Values{"name": {name}})
	if err != nil {
		return err
	}
	branches, _ := page["results"].([]any)
	if len(branches) == 0 {
		fmt.Printf("  Branch '%s' not found\n", name)
		return nil
	}
	branch, _ := branches[0].(map[string]any)
	id, _ := runner.IntField(branch, "id")

	status, _, err := rawRequest(ctx, c, http.MethodDelete,
		fmt.Sprintf("/api/plugins/branching/branches/%d/", id), nil, nil, nil)
	if err != nil {
		return err
	}
	if status == http.StatusOK || status == http.StatusNoContent {
		fmt.Printf("  Deleted branch '%s'\n", name)
	} else {
		fmt.Printf("  Failed to delete branch: %d\n", status)
	}
	return nil
}

// refData holds the reference data needed to create devices: a site, a
// device type, and a device role.
type refData struct {
	SiteID       int
	SiteName     string
	DeviceTypeID int
	RoleID       int
}

// getReferenceData fetches one site, one device type, and one device role to
// use as FK targets for the devices this example creates.
func getReferenceData(ctx context.Context, c *turbobulk.Client) (refData, error) {
	var ref refData

	sites, err := c.RESTGet(ctx, "/api/dcim/sites/", url.Values{"limit": {"1"}})
	if err != nil {
		return ref, err
	}
	siteResults, _ := sites["results"].([]any)
	if len(siteResults) == 0 {
		return ref, &turbobulk.ValidationError{Msg: "turbobulk: no sites found - please create a site first"}
	}
	siteRow, _ := siteResults[0].(map[string]any)
	ref.SiteID, _ = runner.IntField(siteRow, "id")
	ref.SiteName, _ = siteRow["name"].(string)

	deviceTypes, err := c.RESTGet(ctx, "/api/dcim/device-types/", url.Values{"limit": {"1"}})
	if err != nil {
		return ref, err
	}
	dtResults, _ := deviceTypes["results"].([]any)
	if len(dtResults) == 0 {
		return ref, &turbobulk.ValidationError{Msg: "turbobulk: no device types found - please create a device type first"}
	}
	dtRow, _ := dtResults[0].(map[string]any)
	ref.DeviceTypeID, _ = runner.IntField(dtRow, "id")

	roles, err := c.RESTGet(ctx, "/api/dcim/device-roles/", url.Values{"limit": {"1"}})
	if err != nil {
		return ref, err
	}
	roleResults, _ := roles["results"].([]any)
	if len(roleResults) == 0 {
		return ref, &turbobulk.ValidationError{Msg: "turbobulk: no device roles found - please create a device role first"}
	}
	roleRow, _ := roleResults[0].(map[string]any)
	ref.RoleID, _ = runner.IntField(roleRow, "id")

	return ref, nil
}

// bulkInsertToBranch loads 10 new devices into the branch. This is an
// ordinary TurboBulk Load job — the only thing branch-specific about it is
// WithBranch, which routes the operation to the branch schema instead of
// main; the client polls it to completion the normal way.
func bulkInsertToBranch(ctx context.Context, c *turbobulk.Client, name string, ref refData) ([]string, error) {
	fmt.Printf("\n--- Bulk Insert to Branch '%s' ---\n", name)

	deviceNames := make([]string, 10)
	rows := make([]map[string]any, 0, 10)
	for i := 1; i <= 10; i++ {
		devName := fmt.Sprintf("%s-device-%03d", prefix, i)
		deviceNames[i-1] = devName
		rows = append(rows, map[string]any{
			"name":           devName,
			"site_id":        ref.SiteID,
			"device_type_id": ref.DeviceTypeID,
			"role_id":        ref.RoleID,
			"status":         "planned",
			"serial":         fmt.Sprintf("SN-BRANCH-%03d", i),
		})
	}

	path := runner.TempPath("branch_insert.jsonl.gz")
	if err := jsonlutil.Create(rows, path, true); err != nil {
		return nil, err
	}

	fmt.Printf("  Inserting %d devices to branch...\n", len(deviceNames))
	result, err := c.Load(ctx, "dcim.device", path,
		turbobulk.WithMode("insert"),
		turbobulk.WithBranch(name),
	)
	if err != nil {
		return nil, err
	}

	fmt.Printf("  Inserted: %s rows\n", insertedRows(result))
	fmt.Printf("  Changelogs created: %s\n", changelogsCreated(result))

	return deviceNames, nil
}

// verifyBranchIsolation confirms the devices just loaded are visible when
// reading the branch schema but not when reading main. Both reads go
// through NetBox's ordinary REST API: main is a plain GET, the branch read
// sets the X-NetBox-Branch header to the branch's schema ID, exactly as
// netbox-branching requires (and as the Python original's direct session
// call does) — neither goes through TurboBulk's Export.
func verifyBranchIsolation(ctx context.Context, c *turbobulk.Client, branch map[string]any, deviceNames []string) error {
	fmt.Println("\n--- Verify Branch Isolation ---")

	name := branchNameOf(branch)
	schema := schemaID(branch)

	mainDevices, err := c.RESTGet(ctx, "/api/dcim/devices/", url.Values{"name__startswith": {prefix}})
	if err != nil {
		return err
	}
	mainResults, _ := mainDevices["results"].([]any)
	mainCount := len(mainResults)
	fmt.Printf("  Devices in main schema: %d\n", mainCount)

	branchDevices, err := getBranchDevices(ctx, c, schema, url.Values{"name__startswith": {prefix}})
	if err != nil {
		return err
	}
	branchCount := len(branchDevices)
	fmt.Printf("  Devices in branch '%s': %d\n", name, branchCount)

	switch {
	case mainCount == 0 && branchCount == len(deviceNames):
		fmt.Println("  [OK] Data isolation verified - devices only visible in branch")
	case mainCount > 0:
		fmt.Println("  [WARNING] Some devices visible in main - may be from previous run")
	default:
		fmt.Printf("  [WARNING] Expected %d devices in branch, found %d\n", len(deviceNames), branchCount)
	}
	return nil
}

// bulkUpsertInBranch updates up to 5 of the branch's devices by ID: NetBox's
// Device model has a unique constraint on (lower(name), site_id) rather than
// on name alone, so upserting by name is not viable here, and the IDs are
// looked up from the branch first.
func bulkUpsertInBranch(ctx context.Context, c *turbobulk.Client, branch map[string]any, ref refData) error {
	name := branchNameOf(branch)
	schema := schemaID(branch)
	fmt.Printf("\n--- Bulk Upsert in Branch '%s' ---\n", name)

	devices, err := getBranchDevices(ctx, c, schema, url.Values{"name__startswith": {prefix}, "limit": {"5"}})
	if err != nil {
		return err
	}
	if len(devices) > 5 {
		devices = devices[:5]
	}
	if len(devices) == 0 {
		fmt.Println("  No devices found in branch to update")
		return nil
	}

	deviceIDs := make([]int, 0, len(devices))
	for _, d := range devices {
		if id, ok := runner.IntField(d, "id"); ok {
			deviceIDs = append(deviceIDs, id)
		}
	}
	sample := deviceIDs
	if len(sample) > 3 {
		sample = sample[:3]
	}
	fmt.Printf("  Found %d devices to update (IDs: %s...)\n", len(deviceIDs), intListRepr(sample))

	rows := make([]map[string]any, 0, len(devices))
	for i, d := range devices {
		devName, _ := d["name"].(string)
		id, _ := runner.IntField(d, "id")
		rows = append(rows, map[string]any{
			"id":             id,
			"name":           devName,
			"site_id":        ref.SiteID,
			"device_type_id": ref.DeviceTypeID,
			"role_id":        ref.RoleID,
			"status":         "active", // Changed from "planned".
			"serial":         fmt.Sprintf("SN-UPDATED-%03d", i+1),
		})
	}

	path := runner.TempPath("branch_upsert.jsonl.gz")
	if err := jsonlutil.Create(rows, path, true); err != nil {
		return err
	}

	fmt.Printf("  Upserting %d devices in branch...\n", len(deviceIDs))
	// Match by ID (PK) - this always has a unique constraint.
	result, err := c.Load(ctx, "dcim.device", path,
		turbobulk.WithMode("upsert"),
		turbobulk.WithBranch(name),
	)
	if err != nil {
		return err
	}

	fmt.Printf("  Upserted: %s rows\n", insertedRows(result))
	fmt.Printf("  Changelogs created: %s\n", changelogsCreated(result))
	return nil
}

// bulkDeleteInBranch removes devices 006-010 from the branch, keeping
// 001-005 for the "changes" summary that follows.
func bulkDeleteInBranch(ctx context.Context, c *turbobulk.Client, branch map[string]any) error {
	name := branchNameOf(branch)
	schema := schemaID(branch)
	fmt.Printf("\n--- Bulk Delete in Branch '%s' ---\n", name)

	devices, err := getBranchDevices(ctx, c, schema, url.Values{"name__startswith": {prefix + "-device-00"}})
	if err != nil {
		return err
	}

	threshold := prefix + "-device-006"
	var deviceIDs []int
	for _, d := range devices {
		devName, _ := d["name"].(string)
		if devName >= threshold {
			if id, ok := runner.IntField(d, "id"); ok {
				deviceIDs = append(deviceIDs, id)
			}
		}
	}
	if len(deviceIDs) == 0 {
		fmt.Println("  No devices to delete")
		return nil
	}
	fmt.Printf("  Deleting %d devices from branch...\n", len(deviceIDs))

	path := runner.TempPath("branch_delete.jsonl.gz")
	if err := jsonlutil.CreatePK(deviceIDs, path, true); err != nil {
		return err
	}

	result, err := c.Delete(ctx, "dcim.device", path, turbobulk.WithBranch(name))
	if err != nil {
		return err
	}

	fmt.Printf("  Deleted: %s rows\n", deletedRows(result))
	fmt.Printf("  Changelogs created: %s\n", changelogsCreated(result))
	return nil
}

// showBranchChanges prints the branch's status, its ChangeDiff summary (if
// the server exposes one at this endpoint — a 404 or any other failure is
// reported and swallowed, matching the Python original's bare except around
// just this part), and the devices still present in the branch.
func showBranchChanges(ctx context.Context, c *turbobulk.Client, branch map[string]any) error {
	name := branchNameOf(branch)
	schema := schemaID(branch)
	fmt.Println("\n--- Branch Changes Summary ---")

	fmt.Printf("  Branch: %s\n", name)
	fmt.Printf("  Status: %s\n", statusValue(branch))
	fmt.Printf("  Created: %v\n", branch["created"])

	branchID, _ := runner.IntField(branch, "id")
	endpoint := fmt.Sprintf("/api/plugins/branching/branches/%d/changes/", branchID)
	if status, changes, err := restGetAny(ctx, c, endpoint, nil); err != nil {
		fmt.Printf("  Could not retrieve changes: %v\n", err)
	} else if status == http.StatusOK {
		fmt.Println("\n  Changes in branch:")
		printChanges(changes)
	}

	devices, err := getBranchDevices(ctx, c, schema, url.Values{"name__startswith": {prefix}})
	if err != nil {
		return err
	}
	fmt.Printf("\n  Devices remaining in branch: %d\n", len(devices))
	for i, d := range devices {
		if i >= 5 {
			break
		}
		devName, _ := d["name"].(string)
		st, _ := d["status"].(map[string]any)
		stVal, _ := st["value"].(string)
		serial, ok := d["serial"].(string)
		if !ok || serial == "" {
			serial = "N/A"
		}
		fmt.Printf("    - %s: status=%s, serial=%s\n", devName, stVal, serial)
	}
	if len(devices) > 5 {
		fmt.Printf("    ... and %d more\n", len(devices)-5)
	}
	return nil
}

// printChanges prints up to 10 entries from a branch's changes response,
// which the API may shape as either {"results": [...]} or a bare list.
func printChanges(changes any) {
	switch v := changes.(type) {
	case map[string]any:
		results, _ := v["results"].([]any)
		for i, ch := range results {
			if i >= 10 {
				break
			}
			row, _ := ch.(map[string]any)
			action, _ := row["action"].(string)
			if action == "" {
				action = "unknown"
			}
			repr, _ := row["object_repr"].(string)
			if repr == "" {
				repr = "object"
			}
			fmt.Printf("    - %s: %s\n", action, repr)
		}
	case []any:
		for i, ch := range v {
			if i >= 10 {
				break
			}
			fmt.Printf("    - %v\n", ch)
		}
	}
}

// mergeBranch initiates a netbox-branching merge and polls the branch's own
// endpoint until it settles. Like branch provisioning, a merge is
// netbox-branching's own asynchronous operation, not a TurboBulk job: it is
// polled with c.RESTGet in a loop here, at the same two-second interval and
// sixty-iteration cap as the Python original, never with c.WaitForJob.
func mergeBranch(ctx context.Context, c *turbobulk.Client, name string) error {
	fmt.Printf("\n--- Merging Branch '%s' to Main ---\n", name)

	page, err := c.RESTGet(ctx, "/api/plugins/branching/branches/", url.Values{"name": {name}})
	if err != nil {
		return err
	}
	branches, _ := page["results"].([]any)
	if len(branches) == 0 {
		fmt.Printf("  Branch '%s' not found\n", name)
		return nil
	}
	branch, _ := branches[0].(map[string]any)
	branchID, _ := runner.IntField(branch, "id")

	status, body, err := rawRequest(ctx, c, http.MethodPost,
		fmt.Sprintf("/api/plugins/branching/branches/%d/merge/", branchID), nil, nil, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK && status != http.StatusAccepted {
		fmt.Printf("  Merge failed: %d\n", status)
		fmt.Printf("  Response: %s\n", truncateRunes(string(body), 200))
		return nil
	}

	fmt.Println("  Merge initiated")
	endpoint := fmt.Sprintf("/api/plugins/branching/branches/%d/", branchID)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for i := 0; i < 60; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}

		branchNow, err := c.RESTGet(ctx, endpoint, nil)
		if err != nil {
			var httpErr *turbobulk.HTTPError
			if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusNotFound {
				fmt.Println("  Branch merged and deleted")
				return nil
			}
			return err
		}

		st := statusValue(branchNow)
		fmt.Printf("  Branch status: %s\n", st)
		switch st {
		case "merged":
			fmt.Println("  Merge complete!")
			return nil
		case "failed", "reverting":
			fmt.Printf("  Merge failed with status: %s\n", st)
			return nil
		}
	}
	fmt.Println("  Merge timed out")
	return nil
}

// cleanup deletes the test branch (discarding its changes) and any devices
// left over in main from a previous merged run.
func cleanup(ctx context.Context, c *turbobulk.Client) error {
	fmt.Println("\n--- Cleanup ---")

	if err := deleteBranch(ctx, c, branchName); err != nil {
		return err
	}

	// A single page, matching the Python original's use of rest_get rather
	// than rest_get_all here — sufficient at this example's scale (10
	// devices), though it would miss stragglers past the first page on a
	// dirtier instance.
	page, err := c.RESTGet(ctx, "/api/dcim/devices/", url.Values{"name__startswith": {prefix}})
	if err != nil {
		return err
	}
	results, _ := page["results"].([]any)
	var deviceIDs []int
	for _, r := range results {
		row, _ := r.(map[string]any)
		if id, ok := runner.IntField(row, "id"); ok {
			deviceIDs = append(deviceIDs, id)
		}
	}

	if len(deviceIDs) == 0 {
		fmt.Println("  No devices to clean up from main")
		return nil
	}

	path := runner.TempPath("branch_cleanup.jsonl.gz")
	if err := jsonlutil.CreatePK(deviceIDs, path, true); err != nil {
		return err
	}

	result, err := c.Delete(ctx, "dcim.device", path, turbobulk.WithProgress(nil))
	if err != nil {
		return err
	}
	fmt.Printf("  Deleted %d devices from main\n", deletedRowsInt(result))
	return nil
}

// getBranchDevices lists devices from the branch schema identified by
// schemaID, via NetBox's ordinary REST API with the X-NetBox-Branch header —
// netbox-branching's own convention for routing a read to a branch, and not
// something TurboBulk's Export wraps.
func getBranchDevices(ctx context.Context, c *turbobulk.Client, schemaID string, params url.Values) ([]map[string]any, error) {
	status, body, err := rawRequest(ctx, c, http.MethodGet, "/api/dcim/devices/", params, nil,
		map[string]string{"X-NetBox-Branch": schemaID})
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, &turbobulk.HTTPError{StatusCode: status, Status: http.StatusText(status), Body: body}
	}

	var page struct {
		Results []map[string]any `json:"results"`
	}
	if err := json.Unmarshal(body, &page); err != nil {
		return nil, fmt.Errorf("turbobulk: decoding devices response: %w", err)
	}
	return page.Results, nil
}

// restGetAny issues a GET against endpoint and decodes the response into an
// untyped value, unlike c.RESTGet (which always decodes into a JSON object
// and would error on a bare JSON array). This example needs it once: the
// branch changes endpoint's response shape is not guaranteed to be an
// object, mirroring the Python original's isinstance checks on the decoded
// body.
func restGetAny(ctx context.Context, c *turbobulk.Client, endpoint string, params url.Values) (int, any, error) {
	status, body, err := rawRequest(ctx, c, http.MethodGet, endpoint, params, nil, nil)
	if err != nil {
		return 0, nil, err
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return status, nil, nil
	}
	var out any
	if err := json.Unmarshal(body, &out); err != nil {
		return status, nil, fmt.Errorf("turbobulk: decoding response: %w", err)
	}
	return status, out, nil
}

// branchHTTPClient is the transport rawRequest sends every netbox-branching
// call over. It exists only because turbobulk.Client exposes no POST/DELETE
// escape hatch for endpoints outside its own API (see rawRequest below); the
// client's own httpClient field is private, so this cannot reuse it.
//
// CheckRedirect is set to match client.go's own deliberate policy
// (http.ErrUseLastResponse, so redirects are surfaced rather than followed
// silently) — without this, http.DefaultClient's default of auto-following
// redirects would make branch-lifecycle calls behave differently from every
// other request this example makes through the turbobulk package.
//
// What this client can NOT do: honor turbobulk.WithHTTPClient or
// turbobulk.WithInsecureSkipVerify. Both are client-construction options
// that this package-level http.Client, built independently of any
// *turbobulk.Client, never sees. Today that is latent — runner.Client never
// passes either option — but a caller who needs a custom transport or
// skipped TLS verification for branch-lifecycle calls specifically will not
// get it from this example and should say so rather than assume it works.
var branchHTTPClient = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// rawRequest issues an authenticated HTTP request against endpoint (relative
// to c.BaseURL) for the handful of netbox-branching operations that
// TurboBulk's own client does not wrap: creating, deleting, and merging
// branches (POST/DELETE, which c.RESTGet cannot do), and reading
// branch-scoped data via the X-NetBox-Branch header. c.BaseURL and c.Token
// are the only pieces of the client this needs, and both are exported;
// there is no private request builder to reuse for these. It mirrors the
// Python original's direct use of client.session for the same calls.
//
// It returns the raw response body and status code without treating a
// non-2xx status as an error — matching requests.Session before
// raise_for_status() is called. Callers decide, exactly as the Python
// functions being ported do: some raise immediately, others (the
// branching-availability check, the merge-initiation check) inspect the
// status code first.
func rawRequest(ctx context.Context, c *turbobulk.Client, method, endpoint string, params url.Values, jsonBody map[string]any, headers map[string]string) (int, []byte, error) {
	u := c.BaseURL + endpoint
	if len(params) > 0 {
		u += "?" + params.Encode()
	}

	var reader io.Reader
	if jsonBody != nil {
		buf, err := json.Marshal(jsonBody)
		if err != nil {
			return 0, nil, fmt.Errorf("turbobulk: encoding request body: %w", err)
		}
		reader = bytes.NewReader(buf)
	}

	req, err := http.NewRequestWithContext(ctx, method, u, reader)
	if err != nil {
		return 0, nil, fmt.Errorf("turbobulk: build %s %s: %w", method, u, err)
	}
	req.Header.Set("Authorization", bearerOrToken(c.Token))
	if jsonBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := branchHTTPClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("turbobulk: %s %s: %w", method, u, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("turbobulk: read response body: %w", err)
	}
	return resp.StatusCode, body, nil
}

// bearerOrToken reproduces turbobulk.Client's own (unexported) Authorization
// header logic: v2 tokens (prefix "nbt_") use Bearer, legacy tokens use
// Token.
func bearerOrToken(token string) string {
	if strings.HasPrefix(token, "nbt_") {
		return "Bearer " + token
	}
	return "Token " + token
}

// statusValue reads a branch's status field, which different API versions
// represent either as a plain string or as {"value": ..., "label": ...}.
func statusValue(branch map[string]any) string {
	switch s := branch["status"].(type) {
	case map[string]any:
		v, _ := s["value"].(string)
		return v
	case string:
		return s
	default:
		return ""
	}
}

// branchNameOf and schemaID read a branch's "name" and "schema_id" fields.
// schema_id (not the branch's name) is what the X-NetBox-Branch header
// expects.
func branchNameOf(branch map[string]any) string {
	name, _ := branch["name"].(string)
	return name
}

func schemaID(branch map[string]any) string {
	id, _ := branch["schema_id"].(string)
	return id
}

// intListRepr formats ids the way Python's list repr would (e.g. "[1, 2,
// 3]"), for a printed line that otherwise quotes a Python list literally.
func intListRepr(ids []int) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.Itoa(id)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// truncateRunes returns s unchanged if it has at most n runes, otherwise its
// first n runes, matching Python's response.text[:200] character slicing.
func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

// rawIntField reads an integer out of a JobData's Raw field map, for fields
// TurboBulk's JobData type does not model, such as "changelogs_created".
// JSON numbers decode as float64, never int, so this is IntField's
// equivalent for json.RawMessage rather than map[string]any.
func rawIntField(raw map[string]json.RawMessage, key string) (int, bool) {
	v, ok := raw[key]
	if !ok {
		return 0, false
	}
	var n float64
	if err := json.Unmarshal(v, &n); err != nil {
		return 0, false
	}
	return int(n), true
}

// insertedRows reports how many rows a load job inserted, or "N/A" if the
// job result carries no data payload, matching the Python original's
// dict.get(..., 'N/A') fallback.
func insertedRows(result *turbobulk.JobResult) string {
	if result.Data == nil {
		return "N/A"
	}
	return strconv.Itoa(result.Data.RowsInserted)
}

// deletedRows reports how many rows a delete job removed, as a string
// defaulting to "N/A" when the job result carries no data payload, matching
// the Python original's dict.get(..., 'N/A') fallback used in the branch
// delete step.
func deletedRows(result *turbobulk.JobResult) string {
	if result.Data == nil {
		return "N/A"
	}
	return strconv.Itoa(result.Data.RowsDeleted)
}

// deletedRowsInt is deletedRows's int-returning counterpart, matching the
// Python original's dict.get(..., 0) fallback used in cleanup's final
// delete, rather than the "N/A" string fallback the branch-scoped steps use.
func deletedRowsInt(result *turbobulk.JobResult) int {
	if result.Data == nil {
		return 0
	}
	return result.Data.RowsDeleted
}

// changelogsCreated reports how many ObjectChange records a load or delete
// job created in the branch, or "N/A" if unavailable. changelogs_created is
// not a field JobData models, so it is read from Raw.
func changelogsCreated(result *turbobulk.JobResult) string {
	if result.Data == nil {
		return "N/A"
	}
	if n, ok := rawIntField(result.Data.Raw, "changelogs_created"); ok {
		return strconv.Itoa(n)
	}
	return "N/A"
}
