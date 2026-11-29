package topology

import (
	"strings"
	"testing"
)

func TestSmallIsConsistent(t *testing.T) {
	c := Small("t")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.TotalDevices() != 8 || c.TotalCables() != 16 {
		t.Fatalf("devices=%d cables=%d", c.TotalDevices(), c.TotalCables())
	}
	var links []Link
	if err := c.Plan(func(l Link) error { links = append(links, l); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(links) != c.TotalCables() {
		t.Fatalf("plan produced %d links, want %d", len(links), c.TotalCables())
	}
	// Every interface end is used at most once and exists in the generated set.
	ifaces := map[string]int{}
	devices := map[string]int{}
	n := 0
	c.Devices(1, map[string]int{c.SpineTypeSlug(): 1, c.LeafTypeSlug(): 2, c.GPUTypeSlug(): 3}, map[string]int{}, func(d Device) error { n++; devices[d.Name] = n; return nil })
	c.Interfaces(devices, func(i Interface) error {
		for name, id := range devices {
			if id == i.DeviceID {
				ifaces[name+":"+i.Name] = len(ifaces) + 1
			}
		}
		return nil
	})
	if len(ifaces) != c.TotalInterfaces() {
		t.Fatalf("interfaces=%d want %d", len(ifaces), c.TotalInterfaces())
	}
	used := map[string]bool{}
	for _, l := range links {
		for _, end := range []string{l.A, l.B} {
			if _, ok := ifaces[end]; !ok {
				t.Errorf("link %s uses unknown interface %s", l.Label, end)
			}
			if used[end] {
				t.Errorf("interface %s used twice", end)
			}
			used[end] = true
		}
	}
	if !strings.Contains(c.Summary(), "cables          16") {
		t.Errorf("summary = %s", c.Summary())
	}
}

func TestDefaultValidates(t *testing.T) {
	if err := Default("x").Validate(); err != nil {
		t.Fatal(err)
	}
	bad := Small("x")
	bad.LeafPorts = 4
	if err := bad.Validate(); err == nil {
		t.Fatal("oversubscribed leaf accepted")
	}
}
