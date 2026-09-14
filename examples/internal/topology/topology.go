// Package topology generates deterministic spine-leaf GPU datacenter data for
// the TurboBulk examples.
//
// The default configuration describes a fabric of 4,384 devices and roughly
// 34,816 cables. Raising Pods scales it toward the 200,000 cables example 06
// advertises; so does raising NICsPerGPUServer or GPUServersPerLeaf, but each
// server NIC claims a leaf downlink port, so LeafPorts has to grow with them.
// Config.Validate reports a switch that has run out of ports.
package topology

import (
	"fmt"
	"strconv"
	"strings"
)

// Config describes a spine-leaf GPU cluster.
//
// It generates deterministic device and cable data for spine-leaf GPU
// cluster architectures. The topology is designed to represent realistic
// AI/ML datacenter deployments.
//
// Architecture:
//   - Spine switches: high-radix switches at the top of the fabric.
//   - Leaf switches: ToR switches connecting to GPU servers.
//   - GPU servers: high-density GPU compute nodes (like DGX).
//   - Each GPU server has multiple high-speed NICs.
//
// Example topology (default):
//
//	8 pods x 4 spines = 32 spine switches
//	8 pods x 32 leaves = 256 leaf switches
//	256 leaves x 16 servers = 4,096 GPU servers
//	4,096 servers x 8 NICs = 32,768 server connections
//
// Scaling to ~200K cables:
//   - Increase pods to 16 or more. This needs no extra switch ports: a pod is
//     self-contained.
//   - Or increase NICsPerGPUServer or GPUServersPerLeaf, raising LeafPorts to
//     match. Every server NIC claims one leaf downlink port.
//   - Or add management/console cabling.
type Config struct {
	// Pods is the number of pods in the fabric.
	Pods int
	// SpinesPerPod is the number of spine switches per pod.
	SpinesPerPod int
	// LeavesPerPod is the number of leaf switches per pod.
	LeavesPerPod int
	// GPUServersPerLeaf is the number of GPU servers connected to each leaf.
	GPUServersPerLeaf int
	// NICsPerGPUServer is the number of fabric NICs on each GPU server.
	NICsPerGPUServer int

	// SpinePorts is the total number of ports per spine switch.
	SpinePorts int
	// LeafPorts is the total number of ports per leaf switch.
	LeafPorts int

	// Prefix is the naming prefix used for filtering generated objects.
	Prefix string

	// SpineInterfaceType is the NetBox interface type for spine ports.
	SpineInterfaceType string
	// LeafInterfaceType is the NetBox interface type for leaf ports.
	LeafInterfaceType string
	// ServerInterfaceType is the NetBox interface type for GPU server NICs.
	ServerInterfaceType string

	// FabricCableType is the NetBox cable type used for all fabric cables.
	FabricCableType string
	// FabricCableStatus is the NetBox cable status used for all fabric cables.
	FabricCableStatus string
}

// Default returns the standard topology: 8 pods, 32 spines, 256 leaves, and
// 4,096 GPU servers.
func Default() Config {
	return Config{
		Pods: 8, SpinesPerPod: 4, LeavesPerPod: 32,
		GPUServersPerLeaf: 16, NICsPerGPUServer: 8,
		// LeafPorts must cover the uplinks plus one downlink per attached
		// server NIC: 8 + 16*8 = 136. Validate enforces the relation, so a
		// change to GPUServersPerLeaf or NICsPerGPUServer that outgrows the
		// leaf is reported instead of silently generating cables whose
		// leaf-side port has no interface.
		SpinePorts: 64, LeafPorts: 136,
		Prefix:              "gpu-dc",
		SpineInterfaceType:  "400gbase-x-qsfpdd",
		LeafInterfaceType:   "400gbase-x-qsfpdd",
		ServerInterfaceType: "400gbase-x-qsfpdd",
		FabricCableType:     "mmf-om4",
		FabricCableStatus:   "connected",
	}
}

// TotalSpines returns the total number of spine switches.
func (c Config) TotalSpines() int {
	return c.Pods * c.SpinesPerPod
}

// TotalLeaves returns the total number of leaf switches.
func (c Config) TotalLeaves() int {
	return c.Pods * c.LeavesPerPod
}

// TotalGPUServers returns the total number of GPU servers.
func (c Config) TotalGPUServers() int {
	return c.TotalLeaves() * c.GPUServersPerLeaf
}

// TotalDevices returns the total number of devices of every kind.
func (c Config) TotalDevices() int {
	return c.TotalSpines() + c.TotalLeaves() + c.TotalGPUServers()
}

// SpineDownlinks returns the number of downlinks per spine to leaves. All
// spine ports connect to leaves.
//
// Devices, Interfaces, and Cables recompute their port ranges inline rather
// than calling this; Validate consults it to check the port budget.
func (c Config) SpineDownlinks() int {
	return c.SpinePorts
}

// LeafUplinks returns the number of uplinks per leaf to spines: two
// redundant connections to each spine in the pod.
func (c Config) LeafUplinks() int {
	return c.SpinesPerPod * 2
}

// LeafDownlinks returns the number of downlinks per leaf to servers.
//
// Devices, Interfaces, and Cables recompute their port ranges inline rather
// than calling this; Validate consults it to check the port budget.
func (c Config) LeafDownlinks() int {
	return c.LeafPorts - c.LeafUplinks()
}

// Validate reports whether the topology can be cabled as generated. It
// returns nil when every cable Cables would generate has an interface at
// both ends.
//
// Two port budgets have to balance:
//
//   - Each leaf takes one downlink port per attached server NIC, starting
//     after its uplinks, so it needs LeafUplinks() + GPUServersPerLeaf *
//     NICsPerGPUServer ports. Oversubscribe it and Cables generates cables
//     whose leaf-side port number is past the last interface Interfaces
//     created. Those cables load into NetBox with no terminations and show
//     as unconnected.
//   - Each spine takes two ports per leaf in its pod, so it needs
//     2 * LeavesPerPod ports. Oversubscribe it and the spine port formula
//     wraps, landing two cables on one spine interface.
//
// Cables calls this before generating anything. Call it directly to reject
// an operator-supplied configuration before writing to NetBox.
func (c Config) Validate() error {
	if need := c.LeafUplinks() + c.GPUServersPerLeaf*c.NICsPerGPUServer; c.LeafPorts < need {
		return fmt.Errorf(
			"leaf switch oversubscribed: LeafPorts is %d but %d ports are needed "+
				"(LeafUplinks %d + GPUServersPerLeaf %d * NICsPerGPUServer %d); "+
				"raise LeafPorts to %d or attach fewer servers per leaf",
			c.LeafPorts, need, c.LeafUplinks(), c.GPUServersPerLeaf, c.NICsPerGPUServer, need)
	}
	if need := 2 * c.LeavesPerPod; c.SpinePorts < need {
		return fmt.Errorf(
			"spine switch oversubscribed: SpinePorts is %d but %d ports are needed "+
				"(2 redundant links to each of %d leaves per pod); "+
				"raise SpinePorts to %d or use fewer leaves per pod",
			c.SpinePorts, need, c.LeavesPerPod, need)
	}
	return nil
}

// EstimatedCables returns the estimated total cable count: spine-to-leaf
// cables plus leaf-to-server cables.
func (c Config) EstimatedCables() int {
	spineLeaf := c.TotalLeaves() * c.LeafUplinks()
	leafServer := c.TotalGPUServers() * c.NICsPerGPUServer
	return spineLeaf + leafServer
}

// spineName formats the device name for spine s in pod pod.
func spineName(prefix string, pod, s int) string {
	return fmt.Sprintf("%s-spine-p%02d-s%02d", prefix, pod, s)
}

// spineSerial formats the serial number for spine s in pod pod.
func spineSerial(pod, s int) string {
	return fmt.Sprintf("SPN-%02d%02d", pod, s)
}

// leafName formats the device name for leaf l in pod pod.
func leafName(prefix string, pod, l int) string {
	return fmt.Sprintf("%s-leaf-p%02d-r%02d", prefix, pod, l)
}

// leafSerial formats the serial number for leaf l in pod pod.
func leafSerial(pod, l int) string {
	return fmt.Sprintf("LF-%02d%02d", pod, l)
}

// gpuName formats the device name for GPU server g on leaf l in pod pod.
func gpuName(prefix string, pod, l, g int) string {
	return fmt.Sprintf("%s-gpu-p%02d-r%02d-u%02d", prefix, pod, l, g)
}

// gpuSerial formats the serial number for the GPU server with overall index
// serverNum.
func gpuSerial(serverNum int) string {
	return fmt.Sprintf("GPU-%06d", serverNum)
}

// ifaceName formats the interface name for zero-based port index port.
func ifaceName(port int) string {
	return fmt.Sprintf("eth%d", port+1)
}

// fabricCableLabel formats the label for a spine-to-leaf cable at cableIdx.
func fabricCableLabel(prefix string, cableIdx int) string {
	return fmt.Sprintf("%s-fab-%06d", prefix, cableIdx)
}

// serverCableLabel formats the label for a leaf-to-server cable at cableIdx.
func serverCableLabel(prefix string, cableIdx int) string {
	return fmt.Sprintf("%s-srv-%06d", prefix, cableIdx)
}

// spineTypeSlug formats the device type slug and name for a spine switch
// with ports 400G ports. The port count is part of the identity, so a
// change to SpinePorts cannot leave the model name describing a switch of a
// different size.
func spineTypeSlug(prefix string, ports int) string {
	return fmt.Sprintf("%s-spine-%dx400g", prefix, ports)
}

// leafTypeSlug formats the device type slug and name for a leaf switch with
// ports 400G ports.
func leafTypeSlug(prefix string, ports int) string {
	return fmt.Sprintf("%s-leaf-%dx400g", prefix, ports)
}

// gpuTypeSlug formats the device type slug and name for a GPU server with
// nics 400G NICs.
func gpuTypeSlug(prefix string, nics int) string {
	return fmt.Sprintf("%s-gpu-%dx400g", prefix, nics)
}

// DeviceTypes returns the device type definitions for spine, leaf, and GPU
// server devices. Each model name carries the port count it was generated
// with.
func (c Config) DeviceTypes() []map[string]any {
	return []map[string]any{
		{
			"name":         spineTypeSlug(c.Prefix, c.SpinePorts),
			"manufacturer": c.Prefix, // Will need to resolve to ID.
			"model":        fmt.Sprintf("Spine-%dx400G", c.SpinePorts),
			"slug":         spineTypeSlug(c.Prefix, c.SpinePorts),
			"u_height":     2,
		},
		{
			"name":         leafTypeSlug(c.Prefix, c.LeafPorts),
			"manufacturer": c.Prefix,
			"model":        fmt.Sprintf("Leaf-%dx400G", c.LeafPorts),
			"slug":         leafTypeSlug(c.Prefix, c.LeafPorts),
			"u_height":     1,
		},
		{
			"name":         gpuTypeSlug(c.Prefix, c.NICsPerGPUServer),
			"manufacturer": c.Prefix,
			"model":        fmt.Sprintf("GPU-%dx400G", c.NICsPerGPUServer),
			"slug":         gpuTypeSlug(c.Prefix, c.NICsPerGPUServer),
			"u_height":     6, // Typical GPU server height.
		},
	}
}

// DeviceRoles returns the device role definitions for spine, leaf, and GPU
// server devices.
func (c Config) DeviceRoles() []map[string]any {
	return []map[string]any{
		{
			"name":  fmt.Sprintf("%s-spine", c.Prefix),
			"slug":  fmt.Sprintf("%s-spine", c.Prefix),
			"color": "ff0000", // Red.
		},
		{
			"name":  fmt.Sprintf("%s-leaf", c.Prefix),
			"slug":  fmt.Sprintf("%s-leaf", c.Prefix),
			"color": "00ff00", // Green.
		},
		{
			"name":  fmt.Sprintf("%s-gpu-server", c.Prefix),
			"slug":  fmt.Sprintf("%s-gpu-server", c.Prefix),
			"color": "0000ff", // Blue.
		},
	}
}

// Devices generates device records for spines, then leaves, then GPU
// servers. siteID is the FK to the site; typeIDs and roleIDs map device type
// and role slugs to their IDs.
//
// Returns a column-oriented map (column name to column values), matching
// the Python source's Dict[str, List[Any]] shape and the input
// parquetutil.Create expects.
func (c Config) Devices(siteID int, typeIDs, roleIDs map[string]int) map[string][]any {
	// FK columns use DB column names with the _id suffix.
	devices := map[string][]any{
		"name":           {},
		"device_type_id": {}, // FK to device type.
		"role_id":        {}, // FK to device role.
		"site_id":        {}, // FK to site.
		"status":         {},
		"serial":         {},
	}

	// Spine switches.
	spineTypeID := typeIDs[spineTypeSlug(c.Prefix, c.SpinePorts)]
	spineRoleID := roleIDs[fmt.Sprintf("%s-spine", c.Prefix)]

	for pod := range c.Pods {
		for s := range c.SpinesPerPod {
			devices["name"] = append(devices["name"], spineName(c.Prefix, pod, s))
			devices["device_type_id"] = append(devices["device_type_id"], spineTypeID)
			devices["role_id"] = append(devices["role_id"], spineRoleID)
			devices["site_id"] = append(devices["site_id"], siteID)
			devices["status"] = append(devices["status"], "active")
			devices["serial"] = append(devices["serial"], spineSerial(pod, s))
		}
	}

	// Leaf switches.
	leafTypeID := typeIDs[leafTypeSlug(c.Prefix, c.LeafPorts)]
	leafRoleID := roleIDs[fmt.Sprintf("%s-leaf", c.Prefix)]

	for pod := range c.Pods {
		for l := range c.LeavesPerPod {
			devices["name"] = append(devices["name"], leafName(c.Prefix, pod, l))
			devices["device_type_id"] = append(devices["device_type_id"], leafTypeID)
			devices["role_id"] = append(devices["role_id"], leafRoleID)
			devices["site_id"] = append(devices["site_id"], siteID)
			devices["status"] = append(devices["status"], "active")
			devices["serial"] = append(devices["serial"], leafSerial(pod, l))
		}
	}

	// GPU servers.
	gpuTypeID := typeIDs[gpuTypeSlug(c.Prefix, c.NICsPerGPUServer)]
	gpuRoleID := roleIDs[fmt.Sprintf("%s-gpu-server", c.Prefix)]

	serverNum := 0
	for pod := range c.Pods {
		for l := range c.LeavesPerPod {
			for g := range c.GPUServersPerLeaf {
				devices["name"] = append(devices["name"], gpuName(c.Prefix, pod, l, g))
				devices["device_type_id"] = append(devices["device_type_id"], gpuTypeID)
				devices["role_id"] = append(devices["role_id"], gpuRoleID)
				devices["site_id"] = append(devices["site_id"], siteID)
				devices["status"] = append(devices["status"], "active")
				devices["serial"] = append(devices["serial"], gpuSerial(serverNum))
				serverNum++
			}
		}
	}

	return devices
}

// Interfaces generates interface records for all devices. deviceIDs maps
// device name to device ID; a device absent from the map is skipped.
//
// Returns a column-oriented map (column name to column values), matching
// the Python source's Dict[str, List[Any]] shape and the input
// parquetutil.Create expects.
func (c Config) Interfaces(deviceIDs map[string]int) map[string][]any {
	// FK columns use DB column names with the _id suffix.
	interfaces := map[string][]any{
		"device_id":   {}, // FK to device.
		"name":        {},
		"type":        {},
		"enabled":     {},
		"description": {},
	}

	// Spine interfaces.
	for pod := range c.Pods {
		for s := range c.SpinesPerPod {
			deviceName := spineName(c.Prefix, pod, s)
			deviceID, ok := deviceIDs[deviceName]
			if !ok {
				continue
			}

			for port := range c.SpinePorts {
				interfaces["device_id"] = append(interfaces["device_id"], deviceID)
				interfaces["name"] = append(interfaces["name"], ifaceName(port))
				interfaces["type"] = append(interfaces["type"], c.SpineInterfaceType)
				interfaces["enabled"] = append(interfaces["enabled"], true)
				interfaces["description"] = append(interfaces["description"], fmt.Sprintf("Spine port %d", port+1))
			}
		}
	}

	// Leaf interfaces.
	for pod := range c.Pods {
		for l := range c.LeavesPerPod {
			deviceName := leafName(c.Prefix, pod, l)
			deviceID, ok := deviceIDs[deviceName]
			if !ok {
				continue
			}

			for port := range c.LeafPorts {
				var desc string
				if port < c.LeafUplinks() {
					desc = fmt.Sprintf("Uplink to spine %d", port+1)
				} else {
					desc = fmt.Sprintf("Downlink to server %d", port-c.LeafUplinks()+1)
				}

				interfaces["device_id"] = append(interfaces["device_id"], deviceID)
				interfaces["name"] = append(interfaces["name"], ifaceName(port))
				interfaces["type"] = append(interfaces["type"], c.LeafInterfaceType)
				interfaces["enabled"] = append(interfaces["enabled"], true)
				interfaces["description"] = append(interfaces["description"], desc)
			}
		}
	}

	// GPU server interfaces.
	for pod := range c.Pods {
		for l := range c.LeavesPerPod {
			for g := range c.GPUServersPerLeaf {
				deviceName := gpuName(c.Prefix, pod, l, g)
				deviceID, ok := deviceIDs[deviceName]
				if !ok {
					continue
				}

				for nic := range c.NICsPerGPUServer {
					interfaces["device_id"] = append(interfaces["device_id"], deviceID)
					interfaces["name"] = append(interfaces["name"], ifaceName(nic))
					interfaces["type"] = append(interfaces["type"], c.ServerInterfaceType)
					interfaces["enabled"] = append(interfaces["enabled"], true)
					interfaces["description"] = append(interfaces["description"], fmt.Sprintf("Fabric NIC %d", nic+1))
				}
			}
		}
	}

	return interfaces
}

// terminationStage holds one pending cable termination pair: the cable
// label and the "deviceName:interfaceName" keys of its two ends.
type terminationStage struct {
	label string
	aKey  string
	bKey  string
}

// Cables generates cable and cable termination records.
//
// interfaceIDs maps "device_name:interface_name" to interface ID.
// terminationTypeID is the ContentType ID for dcim.interface.
//
// Returns column-oriented maps for cables and terminations (column name to
// column values), matching the Python source's Dict[str, List[Any]] shape.
// terminations is returned as map[string][]any specifically so it chains
// directly into UpdateTerminationsWithCableIDs without conversion.
//
// It returns Validate's error, and generates nothing, when the topology
// cannot be cabled: a leaf or spine short of ports would otherwise yield
// cables with no terminations, which NetBox accepts and displays as
// unconnected.
func (c Config) Cables(interfaceIDs map[string]int, terminationTypeID int) (cables, terminations map[string][]any, err error) {
	if err := c.Validate(); err != nil {
		return nil, nil, err
	}

	cables = map[string][]any{
		"type":   {},
		"status": {},
		"label":  {},
		"color":  {},
	}

	// We'll store termination info indexed by cable label. After loading
	// cables, we'll update with cable IDs.
	var terminationStaging []terminationStage

	cableIdx := 0

	// Spine-to-leaf cables. Each leaf connects to all spines in its pod
	// with redundant links.
	for pod := range c.Pods {
		for l := range c.LeavesPerPod {
			lfName := leafName(c.Prefix, pod, l)
			uplinkPort := 1

			for s := range c.SpinesPerPod {
				spName := spineName(c.Prefix, pod, s)

				// 2 redundant connections per spine.
				for redundant := range 2 {
					// Find the next available port on the leaf.
					leafIface := fmt.Sprintf("%s:eth%d", lfName, uplinkPort)
					// Distribute across spine ports. This is faithful to the
					// Python source: the formula does not depend on s (the
					// spine index), so every spine in the pod maps to the
					// same pair of candidate spine-side port numbers for a
					// given leaf. That is not a transcription oversight.
					spinePort := (l*2+redundant)%c.SpinePorts + 1
					spineIface := fmt.Sprintf("%s:eth%d", spName, spinePort)

					label := fabricCableLabel(c.Prefix, cableIdx)
					cables["type"] = append(cables["type"], c.FabricCableType)
					cables["status"] = append(cables["status"], c.FabricCableStatus)
					cables["label"] = append(cables["label"], label)
					cables["color"] = append(cables["color"], "00ff00") // Green for fabric.

					terminationStaging = append(terminationStaging, terminationStage{label, leafIface, spineIface})
					cableIdx++
					uplinkPort++
				}
			}
		}
	}

	// Leaf-to-server cables.
	for pod := range c.Pods {
		for l := range c.LeavesPerPod {
			lfName := leafName(c.Prefix, pod, l)
			// Start from after uplinks.
			downlinkPort := c.LeafUplinks() + 1

			for g := range c.GPUServersPerLeaf {
				gName := gpuName(c.Prefix, pod, l, g)

				for nic := range c.NICsPerGPUServer {
					leafIface := fmt.Sprintf("%s:eth%d", lfName, downlinkPort)
					gpuIface := fmt.Sprintf("%s:eth%d", gName, nic+1)

					label := serverCableLabel(c.Prefix, cableIdx)
					cables["type"] = append(cables["type"], c.FabricCableType)
					cables["status"] = append(cables["status"], c.FabricCableStatus)
					cables["label"] = append(cables["label"], label)
					cables["color"] = append(cables["color"], "0000ff") // Blue for server.

					terminationStaging = append(terminationStaging, terminationStage{label, leafIface, gpuIface})
					cableIdx++
					downlinkPort++
				}
			}
		}
	}

	// Build termination data using interfaceIDs. FK columns use DB column
	// names with the _id suffix.
	terminations = map[string][]any{
		"cable_id":            {}, // Will be populated after cable load.
		"cable_end":           {},
		"termination_type_id": {}, // FK to ContentType.
		"termination_id":      {}, // ID of the terminated object.
		"_label":              {}, // Temp field to match with cables.
	}

	for _, stage := range terminationStaging {
		aID, aOK := interfaceIDs[stage.aKey]
		bID, bOK := interfaceIDs[stage.bKey]

		if !aOK || !bOK {
			continue
		}

		// A-side.
		terminations["cable_id"] = append(terminations["cable_id"], 0) // Placeholder.
		terminations["cable_end"] = append(terminations["cable_end"], "A")
		terminations["termination_type_id"] = append(terminations["termination_type_id"], terminationTypeID)
		terminations["termination_id"] = append(terminations["termination_id"], aID)
		terminations["_label"] = append(terminations["_label"], stage.label)

		// B-side.
		terminations["cable_id"] = append(terminations["cable_id"], 0) // Placeholder.
		terminations["cable_end"] = append(terminations["cable_end"], "B")
		terminations["termination_type_id"] = append(terminations["termination_type_id"], terminationTypeID)
		terminations["termination_id"] = append(terminations["termination_id"], bID)
		terminations["_label"] = append(terminations["_label"], stage.label)
	}

	return cables, terminations, nil
}

// CheckTerminationCoverage reports cables that would load into NetBox with
// no terminations, showing in the UI as unconnected.
//
// Cables emits a cable row for every link in the topology but stages a
// termination pair only when it can resolve an interface ID for both ends,
// so an interface missing from NetBox costs a cable its terminations while
// leaving the cable itself in the batch. Call this on Cables's output,
// before UpdateTerminationsWithCableIDs drops the "_label" column this
// matches on.
//
// The returned error names the shortfall and up to a few affected labels.
func CheckTerminationCoverage(cables, terminations map[string][]any) error {
	perLabel := make(map[string]int, len(cables["label"]))
	for _, labelAny := range terminations["_label"] {
		if label, ok := labelAny.(string); ok {
			perLabel[label]++
		}
	}

	var short int
	var examples []string
	for _, labelAny := range cables["label"] {
		label, _ := labelAny.(string)
		if perLabel[label] == 2 {
			continue
		}
		short++
		if len(examples) < 3 {
			examples = append(examples, label)
		}
	}
	if short == 0 {
		return nil
	}

	return fmt.Errorf(
		"%s of %s cables have no termination pair (e.g. %s): the interfaces they "+
			"terminate on are missing, so these cables would load unconnected",
		comma(short), comma(len(cables["label"])), strings.Join(examples, ", "))
}

// UpdateTerminationsWithCableIDs updates termination records with actual
// cable IDs.
//
// Call this after loading cables and exporting to get their IDs.
// terminations holds termination data with a "_label" column; labelToID
// maps cable label to cable ID. Rows whose label has no ID are dropped, and
// the returned map has no "_label" column.
func UpdateTerminationsWithCableIDs(terminations map[string][]any, labelToID map[string]int) map[string][]any {
	updated := map[string][]any{
		"cable_id":            {}, // FK uses DB column name with the _id suffix.
		"cable_end":           {},
		"termination_type_id": {}, // FK to ContentType.
		"termination_id":      {},
	}

	labels := terminations["_label"]
	for i, labelAny := range labels {
		label, _ := labelAny.(string)
		cableID, ok := labelToID[label]
		if !ok {
			continue
		}

		updated["cable_id"] = append(updated["cable_id"], cableID)
		updated["cable_end"] = append(updated["cable_end"], terminations["cable_end"][i])
		updated["termination_type_id"] = append(updated["termination_type_id"], terminations["termination_type_id"][i])
		updated["termination_id"] = append(updated["termination_id"], terminations["termination_id"][i])
	}

	return updated
}

// comma formats n with thousands separators, e.g. 34816 -> "34,816". Go's
// fmt package has no equivalent to Python's "{:,}" verb.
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

// Summary returns a human-readable topology summary string.
func (c Config) Summary() string {
	sep := strings.Repeat("=", 50)
	return fmt.Sprintf(`
GPU Datacenter Topology: %s
%s
Pods:                %d
Spine switches:      %d (%d per pod)
Leaf switches:       %d (%d per pod)
GPU servers:         %d (%d per leaf)
NICs per server:     %d
%s
Total devices:       %s
Estimated cables:    %s
`,
		c.Prefix,
		sep,
		c.Pods,
		c.TotalSpines(), c.SpinesPerPod,
		c.TotalLeaves(), c.LeavesPerPod,
		c.TotalGPUServers(), c.GPUServersPerLeaf,
		c.NICsPerGPUServer,
		sep,
		comma(c.TotalDevices()),
		comma(c.EstimatedCables()),
	)
}
