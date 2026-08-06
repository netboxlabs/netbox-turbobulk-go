package topology

import (
	"strconv"
	"strings"
	"testing"
)

func TestDefaultDerivedCounts(t *testing.T) {
	c := Default()
	checks := []struct {
		name string
		got  int
		want int
	}{
		{"TotalSpines", c.TotalSpines(), 32},
		{"TotalLeaves", c.TotalLeaves(), 256},
		{"TotalGPUServers", c.TotalGPUServers(), 4096},
		{"TotalDevices", c.TotalDevices(), 4384},
		{"SpineDownlinks", c.SpineDownlinks(), 64},
		{"LeafUplinks", c.LeafUplinks(), 8},
		{"LeafDownlinks", c.LeafDownlinks(), 56},
		{"EstimatedCables", c.EstimatedCables(), 34816},
	}
	for _, ch := range checks {
		if ch.got != ch.want {
			t.Errorf("%s() = %d, want %d", ch.name, ch.got, ch.want)
		}
	}
}

// A small topology keeps the generated data checkable by hand.
func smallConfig() Config {
	c := Default()
	c.Pods = 2
	c.SpinesPerPod = 2
	c.LeavesPerPod = 2
	c.GPUServersPerLeaf = 2
	c.NICsPerGPUServer = 2
	c.SpinePorts = 8
	c.LeafPorts = 8
	return c
}

func TestDeviceNamesAndCounts(t *testing.T) {
	c := smallConfig()
	devs := c.Devices(1, map[string]int{
		"gpu-dc-spine-64x400g": 10,
		"gpu-dc-leaf-64x400g":  11,
		"gpu-dc-gpu-8x400g":    12,
	}, map[string]int{
		"gpu-dc-spine":      20,
		"gpu-dc-leaf":       21,
		"gpu-dc-gpu-server": 22,
	})

	names := devs["name"]
	// 2*2 spines + 2*2 leaves + 4 leaves * 2 servers = 4 + 4 + 8 = 16
	if len(names) != 16 {
		t.Fatalf("generated %d devices, want 16", len(names))
	}
	if names[0] != "gpu-dc-spine-p00-s00" {
		t.Errorf("first device = %v, want gpu-dc-spine-p00-s00", names[0])
	}
	if names[3] != "gpu-dc-spine-p01-s01" {
		t.Errorf("devices[3] = %v, want gpu-dc-spine-p01-s01", names[3])
	}
	if names[4] != "gpu-dc-leaf-p00-r00" {
		t.Errorf("devices[4] = %v, want gpu-dc-leaf-p00-r00", names[4])
	}
	if names[8] != "gpu-dc-gpu-p00-r00-u00" {
		t.Errorf("devices[8] = %v, want gpu-dc-gpu-p00-r00-u00", names[8])
	}

	serials := devs["serial"]
	if serials[0] != "SPN-0000" {
		t.Errorf("spine serial = %v, want SPN-0000", serials[0])
	}
	if serials[4] != "LF-0000" {
		t.Errorf("leaf serial = %v, want LF-0000", serials[4])
	}
	if serials[8] != "GPU-000000" {
		t.Errorf("first GPU serial = %v, want GPU-000000", serials[8])
	}
	if serials[15] != "GPU-000007" {
		t.Errorf("last GPU serial = %v, want GPU-000007", serials[15])
	}

	// FK columns must carry the _id suffix.
	for _, col := range []string{"device_type_id", "role_id", "site_id"} {
		if _, ok := devs[col]; !ok {
			t.Errorf("devices missing FK column %q", col)
		}
	}
	siteIDs := devs["site_id"]
	if siteIDs[0] != 1 {
		t.Errorf("site_id = %v, want 1", siteIDs[0])
	}
}

func TestInterfaceGeneration(t *testing.T) {
	c := smallConfig()
	devIDs := map[string]int{}
	id := 100
	for pod := range c.Pods {
		for s := range c.SpinesPerPod {
			devIDs[spineName(c.Prefix, pod, s)] = id
			id++
		}
	}
	for pod := range c.Pods {
		for l := range c.LeavesPerPod {
			devIDs[leafName(c.Prefix, pod, l)] = id
			id++
		}
	}
	for pod := range c.Pods {
		for l := range c.LeavesPerPod {
			for g := range c.GPUServersPerLeaf {
				devIDs[gpuName(c.Prefix, pod, l, g)] = id
				id++
			}
		}
	}

	ifaces := c.Interfaces(devIDs)
	names := ifaces["name"]
	// 4 spines*8 + 4 leaves*8 + 8 servers*2 = 32 + 32 + 16 = 80
	if len(names) != 80 {
		t.Fatalf("generated %d interfaces, want 80", len(names))
	}
	if names[0] != "eth1" {
		t.Errorf("first interface = %v, want eth1", names[0])
	}

	descs := ifaces["description"]
	if descs[0] != "Spine port 1" {
		t.Errorf("spine desc = %v, want \"Spine port 1\"", descs[0])
	}
	// Leaf interfaces start at index 32. LeafUplinks = SpinesPerPod*2 = 4,
	// so ports 1-4 are uplinks and 5-8 are downlinks.
	if descs[32] != "Uplink to spine 1" {
		t.Errorf("leaf desc[0] = %v, want \"Uplink to spine 1\"", descs[32])
	}
	if descs[36] != "Downlink to server 1" {
		t.Errorf("leaf desc[4] = %v, want \"Downlink to server 1\"", descs[36])
	}
	if descs[64] != "Fabric NIC 1" {
		t.Errorf("gpu desc[0] = %v, want \"Fabric NIC 1\"", descs[64])
	}

	if _, ok := ifaces["device_id"]; !ok {
		t.Error("interfaces missing device_id FK column")
	}
}

func TestInterfacesSkipUnknownDevices(t *testing.T) {
	c := smallConfig()
	// An empty device map means every lookup misses.
	ifaces := c.Interfaces(map[string]int{})
	names := ifaces["name"]
	if len(names) != 0 {
		t.Errorf("generated %d interfaces for unknown devices, want 0", len(names))
	}
}

func TestCableGenerationCountsAndLabels(t *testing.T) {
	c := smallConfig()

	// Build a complete interface map so no pair is skipped.
	ifaceIDs := map[string]int{}
	id := 1000
	add := func(dev string, ports int) {
		for p := 1; p <= ports; p++ {
			ifaceIDs[dev+":eth"+strconv.Itoa(p)] = id
			id++
		}
	}
	for pod := range c.Pods {
		for s := range c.SpinesPerPod {
			add(spineName(c.Prefix, pod, s), c.SpinePorts)
		}
		for l := range c.LeavesPerPod {
			add(leafName(c.Prefix, pod, l), c.LeafPorts)
			for g := range c.GPUServersPerLeaf {
				add(gpuName(c.Prefix, pod, l, g), c.NICsPerGPUServer)
			}
		}
	}

	cables, terms := c.Cables(ifaceIDs, 42)

	labels := cables["label"]
	// Spine-leaf: 4 leaves * LeafUplinks(4) = 16.
	// Leaf-server: 8 servers * 2 NICs = 16. Total 32.
	if len(labels) != 32 {
		t.Fatalf("generated %d cables, want 32", len(labels))
	}
	if labels[0] != "gpu-dc-fab-000000" {
		t.Errorf("first label = %v, want gpu-dc-fab-000000", labels[0])
	}
	if labels[15] != "gpu-dc-fab-000015" {
		t.Errorf("labels[15] = %v, want gpu-dc-fab-000015", labels[15])
	}
	// The cable index keeps counting across the two loops.
	if labels[16] != "gpu-dc-srv-000016" {
		t.Errorf("labels[16] = %v, want gpu-dc-srv-000016 (shared counter)", labels[16])
	}

	colors := cables["color"]
	if colors[0] != "00ff00" {
		t.Errorf("fabric color = %v, want 00ff00", colors[0])
	}
	if colors[16] != "0000ff" {
		t.Errorf("server color = %v, want 0000ff", colors[16])
	}

	// Two terminations per cable.
	ends := terms["cable_end"]
	if len(ends) != 64 {
		t.Fatalf("generated %d terminations, want 64", len(ends))
	}
	if ends[0] != "A" || ends[1] != "B" {
		t.Errorf("termination ends = %v, %v; want A then B", ends[0], ends[1])
	}

	ctIDs := terms["termination_type_id"]
	if ctIDs[0] != 42 {
		t.Errorf("termination_type_id = %v, want the ContentType ID 42", ctIDs[0])
	}
	cableIDs := terms["cable_id"]
	if cableIDs[0] != 0 {
		t.Errorf("cable_id = %v, want the 0 placeholder", cableIDs[0])
	}
}

func TestCablesSkipPairsWithMissingInterfaces(t *testing.T) {
	c := smallConfig()
	// No interfaces at all, so every pair is skipped.
	cables, terms := c.Cables(map[string]int{}, 42)

	labels := cables["label"]
	if len(labels) != 32 {
		t.Errorf("cables = %d, want 32 (cables are still generated)", len(labels))
	}
	ends := terms["cable_end"]
	if len(ends) != 0 {
		t.Errorf("terminations = %d, want 0 when interfaces are unknown", len(ends))
	}
}

func TestUpdateTerminationsWithCableIDs(t *testing.T) {
	terms := map[string][]any{
		"cable_id":            {0, 0, 0, 0},
		"cable_end":           {"A", "B", "A", "B"},
		"termination_type_id": {42, 42, 42, 42},
		"termination_id":      {1, 2, 3, 4},
		"_label":              {"c-1", "c-1", "c-2", "c-2"},
	}

	got := UpdateTerminationsWithCableIDs(terms, map[string]int{"c-1": 500})

	// c-2 has no cable ID, so both of its rows drop out.
	if len(got["cable_id"]) != 2 {
		t.Fatalf("kept %d rows, want 2", len(got["cable_id"]))
	}
	if got["cable_id"][0] != 500 || got["cable_id"][1] != 500 {
		t.Errorf("cable_id = %v, want both 500", got["cable_id"])
	}
	if _, ok := got["_label"]; ok {
		t.Error("_label must be dropped from the result")
	}
	if got["termination_id"][1] != 2 {
		t.Errorf("termination_id = %v, want the original values preserved", got["termination_id"])
	}
}

// TestCablesChainIntoUpdateTerminations pins the workflow that broke once
// before: Cables's terminations output must be directly usable, with no
// conversion, as UpdateTerminationsWithCableIDs's input. Both must agree on
// map[string][]any.
func TestCablesChainIntoUpdateTerminations(t *testing.T) {
	c := smallConfig()

	ifaceIDs := map[string]int{}
	id := 2000
	add := func(dev string, ports int) {
		for p := 1; p <= ports; p++ {
			ifaceIDs[dev+":eth"+strconv.Itoa(p)] = id
			id++
		}
	}
	for pod := range c.Pods {
		for s := range c.SpinesPerPod {
			add(spineName(c.Prefix, pod, s), c.SpinePorts)
		}
		for l := range c.LeavesPerPod {
			add(leafName(c.Prefix, pod, l), c.LeafPorts)
			for g := range c.GPUServersPerLeaf {
				add(gpuName(c.Prefix, pod, l, g), c.NICsPerGPUServer)
			}
		}
	}

	cables, terms := c.Cables(ifaceIDs, 42)

	// Build a label -> cable ID map, as if cables had just been loaded and
	// their generated IDs read back.
	labelToID := map[string]int{}
	for i, label := range cables["label"] {
		labelToID[label.(string)] = 9000 + i
	}

	// No conversion between Cables's output and this call: both are
	// map[string][]any.
	updated := UpdateTerminationsWithCableIDs(terms, labelToID)

	if len(updated["cable_id"]) != len(terms["cable_end"]) {
		t.Fatalf("kept %d rows, want all %d terminations", len(updated["cable_id"]), len(terms["cable_end"]))
	}
	if _, ok := updated["_label"]; ok {
		t.Error("_label must be dropped from the chained result")
	}
	firstLabel := cables["label"][0].(string)
	if updated["cable_id"][0] != labelToID[firstLabel] {
		t.Errorf("cable_id[0] = %v, want %v", updated["cable_id"][0], labelToID[firstLabel])
	}
}

func TestDeviceTypesAndRoles(t *testing.T) {
	c := Default()

	types := c.DeviceTypes()
	if len(types) != 3 {
		t.Fatalf("got %d device types, want 3", len(types))
	}
	if types[0]["slug"] != "gpu-dc-spine-64x400g" {
		t.Errorf("types[0][slug] = %v", types[0]["slug"])
	}
	if types[2]["u_height"] != 6 {
		t.Errorf("GPU server u_height = %v, want 6", types[2]["u_height"])
	}

	roles := c.DeviceRoles()
	if len(roles) != 3 {
		t.Fatalf("got %d roles, want 3", len(roles))
	}
	if roles[0]["color"] != "ff0000" {
		t.Errorf("spine role color = %v, want ff0000", roles[0]["color"])
	}
}

func TestSummaryMentionsKeyNumbers(t *testing.T) {
	got := Default().Summary()
	for _, want := range []string{"gpu-dc", "4,384", "34,816"} {
		if !strings.Contains(got, want) {
			t.Errorf("Summary() = %q, missing %q", got, want)
		}
	}
}
