package main

import (
	"strings"
	"testing"

	"github.com/netboxlabs/netbox-turbobulk-go"
)

func TestCheckLoadedRows(t *testing.T) {
	tests := []struct {
		name      string
		submitted int
		result    *turbobulk.JobResult
		wantErr   string
	}{
		{
			name:      "every row written",
			submitted: 34816,
			result:    &turbobulk.JobResult{Data: &turbobulk.JobData{RowsAffected: 34816}},
		},
		{
			name:      "short load is reported",
			submitted: 34816,
			result:    &turbobulk.JobResult{Data: &turbobulk.JobData{RowsAffected: 16384}},
			wantErr:   "18,432 missing",
		},
		{
			// An absent data block means the count is unknown, not zero. A
			// successful load must not be failed on missing telemetry.
			name:      "no data block leaves the count unchecked",
			submitted: 34816,
			result:    &turbobulk.JobResult{},
		},
		{
			// The server may report more than submitted (an upsert touching
			// existing rows). Only a shortfall is a problem.
			name:      "more rows than submitted is not an error",
			submitted: 100,
			result:    &turbobulk.JobResult{Data: &turbobulk.JobData{RowsAffected: 120}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkLoadedRows("cable", tt.submitted, tt.result)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("checkLoadedRows() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("checkLoadedRows() = nil, want an error mentioning %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("checkLoadedRows() = %q, want it to mention %q", err, tt.wantErr)
			}
			if !strings.Contains(err.Error(), "cable") {
				t.Errorf("checkLoadedRows() = %q, want it to name the object type", err)
			}
		})
	}
}

func TestCheckCableIDCoverage(t *testing.T) {
	labels := []any{"gpu-dc-fab-000000", "gpu-dc-fab-000001", "gpu-dc-srv-000002"}

	full := map[string]int{
		"gpu-dc-fab-000000": 1,
		"gpu-dc-fab-000001": 2,
		"gpu-dc-srv-000002": 3,
	}
	if err := checkCableIDCoverage(labels, full); err != nil {
		t.Errorf("checkCableIDCoverage() with every ID present = %v, want nil", err)
	}

	partial := map[string]int{"gpu-dc-fab-000000": 1}
	err := checkCableIDCoverage(labels, partial)
	if err == nil {
		t.Fatal("checkCableIDCoverage() = nil, want an error for the 2 cables with no ID")
	}
	if !strings.Contains(err.Error(), "2 of 3") {
		t.Errorf("checkCableIDCoverage() = %q, want it to report 2 of 3", err)
	}
	// The message must name labels the operator can search for in NetBox.
	if !strings.Contains(err.Error(), "gpu-dc-fab-000001") {
		t.Errorf("checkCableIDCoverage() = %q, want an example label", err)
	}
}
