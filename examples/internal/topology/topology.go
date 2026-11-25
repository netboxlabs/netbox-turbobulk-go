// Package topology generates a deterministic spine-leaf GPU datacenter for
// the gpu-datacenter example: device types, roles, devices, interfaces and a
// complete cable plan.
//
// It mirrors the Python examples' common/topology.py. Generation is streamed
// through callbacks so a 200,000-cable plan never has to sit in memory; the
// plan is a pure function of Config, so the same labels and port assignments
// come out every time, which is what lets cables be matched back to their
// terminations after a load.
package topology

import (
	"fmt"
	"strings"
)

// Config describes a spine-leaf GPU cluster.
//
// Each pod has SpinesPerPod spines and LeavesPerPod leaves. Every leaf has two
// redundant uplinks to each spine in its pod and one downlink per NIC of each
// attached GPU server. Validate checks that the switch port counts cover that.
type Config struct {
	Pods              int
	SpinesPerPod      int
	LeavesPerPod      int
	GPUServersPerLeaf int
	NICsPerGPUServer  int

	// SpinePorts and LeafPorts are the port counts of the switch models.
	SpinePorts int
	LeafPorts  int

	// Prefix names every generated object so a design can be found and removed.
	Prefix string

	SpineInterfaceType  string
	LeafInterfaceType   string
	ServerInterfaceType string
	FabricCableType     string
	FabricCableStatus   string
}

// Default is the Python examples' full-size topology: 8 pods, 32 spines,
// 256 leaves, 4,096 GPU servers and about 35,000 cables. Raise Pods for the
// 200,000-cable design the example was written for.
func Default(prefix string) Config {
	return Config{
		Pods: 8, SpinesPerPod: 4, LeavesPerPod: 32, GPUServersPerLeaf: 16, NICsPerGPUServer: 8,
		// 8 uplinks + 16 servers x 8 NICs = 136 leaf ports.
		SpinePorts: 64, LeafPorts: 136,
		Prefix:              prefix,
		SpineInterfaceType:  "400gbase-x-qsfpdd",
		LeafInterfaceType:   "400gbase-x-qsfpdd",
		ServerInterfaceType: "400gbase-x-qsfpdd",
		FabricCableType:     "mmf-om4",
		FabricCableStatus:   "connected",
	}
}

// Small is a one-pod topology (2 spines, 2 leaves, 4 GPU servers, 16 cables)
// that runs in seconds. It is the gpu-datacenter example's default.
func Small(prefix string) Config {
	c := Default(prefix)
	c.Pods, c.SpinesPerPod, c.LeavesPerPod, c.GPUServersPerLeaf, c.NICsPerGPUServer = 1, 2, 2, 2, 2
	c.SpinePorts, c.LeafPorts = 8, 8
	return c
}

// TotalSpines returns the number of spine switches.
func (c Config) TotalSpines() int { return c.Pods * c.SpinesPerPod }

// TotalLeaves returns the number of leaf switches.
func (c Config) TotalLeaves() int { return c.Pods * c.LeavesPerPod }

// TotalGPUServers returns the number of GPU servers.
func (c Config) TotalGPUServers() int { return c.TotalLeaves() * c.GPUServersPerLeaf }

// TotalDevices returns the number of devices of every kind.
func (c Config) TotalDevices() int { return c.TotalSpines() + c.TotalLeaves() + c.TotalGPUServers() }

// LeafUplinks returns the uplink ports per leaf: two to each spine in the pod.
func (c Config) LeafUplinks() int { return c.SpinesPerPod * 2 }

// TotalInterfaces returns the number of interfaces Interfaces will generate.
func (c Config) TotalInterfaces() int {
	return c.TotalSpines()*c.SpinePorts + c.TotalLeaves()*c.LeafPorts + c.TotalGPUServers()*c.NICsPerGPUServer
}

// TotalCables returns the number of cables Plan will generate.
func (c Config) TotalCables() int {
	return c.TotalLeaves()*c.LeafUplinks() + c.TotalGPUServers()*c.NICsPerGPUServer
}

// Validate reports a switch model that has too few ports for the plan.
func (c Config) Validate() error {
	if c.Pods < 1 || c.SpinesPerPod < 1 || c.LeavesPerPod < 1 || c.GPUServersPerLeaf < 1 || c.NICsPerGPUServer < 1 {
		return fmt.Errorf("topology: every dimension must be at least 1")
	}
	if need := c.LeafUplinks() + c.GPUServersPerLeaf*c.NICsPerGPUServer; c.LeafPorts < need {
		return fmt.Errorf("topology: leaf has %d ports but needs %d (%d uplinks + %d servers x %d NICs); raise --leaf-ports", c.LeafPorts, need, c.LeafUplinks(), c.GPUServersPerLeaf, c.NICsPerGPUServer)
	}
	if need := 2 * c.LeavesPerPod; c.SpinePorts < need {
		return fmt.Errorf("topology: spine has %d ports but needs %d (2 links to each of %d leaves); raise --spine-ports", c.SpinePorts, need, c.LeavesPerPod)
	}
	return nil
}

// Summary renders the topology dimensions.
func (c Config) Summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "GPU datacenter topology %q\n", c.Prefix)
	fmt.Fprintf(&b, "  pods            %d\n", c.Pods)
	fmt.Fprintf(&b, "  spine switches  %d (%d per pod, %d ports)\n", c.TotalSpines(), c.SpinesPerPod, c.SpinePorts)
	fmt.Fprintf(&b, "  leaf switches   %d (%d per pod, %d ports)\n", c.TotalLeaves(), c.LeavesPerPod, c.LeafPorts)
	fmt.Fprintf(&b, "  GPU servers     %d (%d per leaf, %d NICs each)\n", c.TotalGPUServers(), c.GPUServersPerLeaf, c.NICsPerGPUServer)
	fmt.Fprintf(&b, "  devices         %d\n", c.TotalDevices())
	fmt.Fprintf(&b, "  interfaces      %d\n", c.TotalInterfaces())
	fmt.Fprintf(&b, "  cables          %d\n", c.TotalCables())
	return b.String()
}

// Names.

func (c Config) spineName(pod, s int) string {
	return fmt.Sprintf("%s-spine-p%02d-s%02d", c.Prefix, pod, s)
}

func (c Config) leafName(pod, l int) string {
	return fmt.Sprintf("%s-leaf-p%02d-r%02d", c.Prefix, pod, l)
}

func (c Config) gpuName(pod, l, g int) string {
	return fmt.Sprintf("%s-gpu-p%02d-r%02d-u%02d", c.Prefix, pod, l, g)
}

// SpineTypeSlug names the spine switch device type.
func (c Config) SpineTypeSlug() string {
	return fmt.Sprintf("%s-spine-%dx400g", c.Prefix, c.SpinePorts)
}

// LeafTypeSlug names the leaf switch device type.
func (c Config) LeafTypeSlug() string { return fmt.Sprintf("%s-leaf-%dx400g", c.Prefix, c.LeafPorts) }

// GPUTypeSlug names the GPU server device type.
func (c Config) GPUTypeSlug() string {
	return fmt.Sprintf("%s-gpu-%dx400g", c.Prefix, c.NICsPerGPUServer)
}

// SpineRoleSlug names the spine role.
func (c Config) SpineRoleSlug() string { return c.Prefix + "-spine" }

// LeafRoleSlug names the leaf role.
func (c Config) LeafRoleSlug() string { return c.Prefix + "-leaf" }

// GPURoleSlug names the GPU server role.
func (c Config) GPURoleSlug() string { return c.Prefix + "-gpu-server" }

// DeviceType is a dcim.devicetype row (manufacturer_id filled by the caller).
type DeviceType struct {
	ManufacturerID int    `json:"manufacturer_id"`
	Model          string `json:"model"`
	Slug           string `json:"slug"`
	UHeight        int    `json:"u_height"`
}

// DeviceTypes returns the spine, leaf and GPU server device types.
func (c Config) DeviceTypes(manufacturerID int) []DeviceType {
	return []DeviceType{
		{manufacturerID, fmt.Sprintf("Spine-%dx400G", c.SpinePorts), c.SpineTypeSlug(), 2},
		{manufacturerID, fmt.Sprintf("Leaf-%dx400G", c.LeafPorts), c.LeafTypeSlug(), 1},
		{manufacturerID, fmt.Sprintf("GPU-%dx400G", c.NICsPerGPUServer), c.GPUTypeSlug(), 6},
	}
}

// Role is a dcim.devicerole row.
type Role struct {
	Name  string `json:"name"`
	Slug  string `json:"slug"`
	Color string `json:"color"`
}

// Roles returns the spine, leaf and GPU server roles.
func (c Config) Roles() []Role {
	return []Role{
		{c.SpineRoleSlug(), c.SpineRoleSlug(), "ff0000"},
		{c.LeafRoleSlug(), c.LeafRoleSlug(), "00ff00"},
		{c.GPURoleSlug(), c.GPURoleSlug(), "0000ff"},
	}
}

// Device is a dcim.device row.
type Device struct {
	Name         string `json:"name"`
	DeviceTypeID int    `json:"device_type_id"`
	RoleID       int    `json:"role_id"`
	SiteID       int    `json:"site_id"`
	Status       string `json:"status"`
	Serial       string `json:"serial"`
}

// Devices streams every device to emit. typeIDs and roleIDs map slugs to IDs.
func (c Config) Devices(siteID int, typeIDs, roleIDs map[string]int, emit func(Device) error) error {
	for pod := 0; pod < c.Pods; pod++ {
		for s := 0; s < c.SpinesPerPod; s++ {
			if err := emit(Device{c.spineName(pod, s), typeIDs[c.SpineTypeSlug()], roleIDs[c.SpineRoleSlug()], siteID, "active", fmt.Sprintf("SPN-%02d%02d", pod, s)}); err != nil {
				return err
			}
		}
	}
	for pod := 0; pod < c.Pods; pod++ {
		for l := 0; l < c.LeavesPerPod; l++ {
			if err := emit(Device{c.leafName(pod, l), typeIDs[c.LeafTypeSlug()], roleIDs[c.LeafRoleSlug()], siteID, "active", fmt.Sprintf("LF-%02d%02d", pod, l)}); err != nil {
				return err
			}
		}
	}
	n := 0
	for pod := 0; pod < c.Pods; pod++ {
		for l := 0; l < c.LeavesPerPod; l++ {
			for g := 0; g < c.GPUServersPerLeaf; g++ {
				if err := emit(Device{c.gpuName(pod, l, g), typeIDs[c.GPUTypeSlug()], roleIDs[c.GPURoleSlug()], siteID, "active", fmt.Sprintf("GPU-%06d", n)}); err != nil {
					return err
				}
				n++
			}
		}
	}
	return nil
}

// Interface is a dcim.interface row.
type Interface struct {
	DeviceID    int    `json:"device_id"`
	Name        string `json:"name"`
	Type        string `json:"type"`
	Enabled     bool   `json:"enabled"`
	Description string `json:"description"`
}

// Interfaces streams every interface to emit. deviceIDs maps device name to
// ID; devices missing from the map are skipped.
func (c Config) Interfaces(deviceIDs map[string]int, emit func(Interface) error) error {
	ports := func(name string, count int, ifType string, describe func(int) string) error {
		id, ok := deviceIDs[name]
		if !ok {
			return nil
		}
		for p := 0; p < count; p++ {
			if err := emit(Interface{id, fmt.Sprintf("eth%d", p+1), ifType, true, describe(p)}); err != nil {
				return err
			}
		}
		return nil
	}
	for pod := 0; pod < c.Pods; pod++ {
		for s := 0; s < c.SpinesPerPod; s++ {
			if err := ports(c.spineName(pod, s), c.SpinePorts, c.SpineInterfaceType, func(p int) string { return fmt.Sprintf("Spine port %d", p+1) }); err != nil {
				return err
			}
		}
	}
	for pod := 0; pod < c.Pods; pod++ {
		for l := 0; l < c.LeavesPerPod; l++ {
			if err := ports(c.leafName(pod, l), c.LeafPorts, c.LeafInterfaceType, func(p int) string {
				if p < c.LeafUplinks() {
					return fmt.Sprintf("Uplink to spine %d", p+1)
				}
				return fmt.Sprintf("Downlink to server %d", p-c.LeafUplinks()+1)
			}); err != nil {
				return err
			}
		}
	}
	for pod := 0; pod < c.Pods; pod++ {
		for l := 0; l < c.LeavesPerPod; l++ {
			for g := 0; g < c.GPUServersPerLeaf; g++ {
				if err := ports(c.gpuName(pod, l, g), c.NICsPerGPUServer, c.ServerInterfaceType, func(p int) string { return fmt.Sprintf("Fabric NIC %d", p+1) }); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Link is one planned cable: a label and the two interfaces it joins, each
// written as "device-name:eth-name".
type Link struct {
	Label string
	Color string
	A, B  string
}

// Plan streams the cable plan to emit in a fixed order: spine-leaf fabric
// links first (green), then leaf-server links (blue).
func (c Config) Plan(emit func(Link) error) error {
	if err := c.Validate(); err != nil {
		return err
	}
	idx := 0
	for pod := 0; pod < c.Pods; pod++ {
		for l := 0; l < c.LeavesPerPod; l++ {
			leaf := c.leafName(pod, l)
			uplink := 1
			for s := 0; s < c.SpinesPerPod; s++ {
				spine := c.spineName(pod, s)
				for r := 0; r < 2; r++ {
					spinePort := (l*2+r)%c.SpinePorts + 1
					link := Link{
						Label: fmt.Sprintf("%s-fab-%06d", c.Prefix, idx),
						Color: "00ff00",
						A:     fmt.Sprintf("%s:eth%d", leaf, uplink),
						B:     fmt.Sprintf("%s:eth%d", spine, spinePort),
					}
					if err := emit(link); err != nil {
						return err
					}
					idx++
					uplink++
				}
			}
		}
	}
	for pod := 0; pod < c.Pods; pod++ {
		for l := 0; l < c.LeavesPerPod; l++ {
			leaf := c.leafName(pod, l)
			downlink := c.LeafUplinks() + 1
			for g := 0; g < c.GPUServersPerLeaf; g++ {
				gpu := c.gpuName(pod, l, g)
				for nic := 0; nic < c.NICsPerGPUServer; nic++ {
					link := Link{
						Label: fmt.Sprintf("%s-srv-%06d", c.Prefix, idx),
						Color: "0000ff",
						A:     fmt.Sprintf("%s:eth%d", leaf, downlink),
						B:     fmt.Sprintf("%s:eth%d", gpu, nic+1),
					}
					if err := emit(link); err != nil {
						return err
					}
					idx++
					downlink++
				}
			}
		}
	}
	return nil
}

// Cable is a dcim.cable row.
type Cable struct {
	Type   string `json:"type"`
	Status string `json:"status"`
	Label  string `json:"label"`
	Color  string `json:"color"`
}

// Cables streams one Cable per planned link.
func (c Config) Cables(emit func(Cable) error) error {
	return c.Plan(func(l Link) error {
		return emit(Cable{c.FabricCableType, c.FabricCableStatus, l.Label, l.Color})
	})
}

// Termination is a dcim.cabletermination row. TerminationTypeID is the
// ContentType ID of dcim.interface; TerminationID the interface ID.
type Termination struct {
	CableID           int    `json:"cable_id"`
	CableEnd          string `json:"cable_end"`
	TerminationTypeID int    `json:"termination_type_id"`
	TerminationID     int    `json:"termination_id"`
}

// Terminations streams the A and B terminations of every planned link whose
// cable and both interfaces are known. cableIDs maps label to cable ID and
// interfaceIDs maps "device:interface" to interface ID. It returns how many
// links were skipped for missing IDs.
func (c Config) Terminations(cableIDs, interfaceIDs map[string]int, interfaceTypeID int, emit func(Termination) error) (skipped int, err error) {
	err = c.Plan(func(l Link) error {
		cable, ok1 := cableIDs[l.Label]
		a, ok2 := interfaceIDs[l.A]
		b, ok3 := interfaceIDs[l.B]
		if !ok1 || !ok2 || !ok3 {
			skipped++
			return nil
		}
		if err := emit(Termination{cable, "A", interfaceTypeID, a}); err != nil {
			return err
		}
		return emit(Termination{cable, "B", interfaceTypeID, b})
	})
	return skipped, err
}
