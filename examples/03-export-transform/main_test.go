package main

import (
	"strings"
	"testing"
)

// TestCheckFilterPrefixRequiresAPrefix pins the guard that stops a flagless
// run from exporting, rewriting, and upserting every site in the instance.
func TestCheckFilterPrefixRequiresAPrefix(t *testing.T) {
	for _, p := range []string{"", "   "} {
		err := checkFilterPrefix(p)
		if err == nil {
			t.Errorf("checkFilterPrefix(%q) = nil, want an error", p)
			continue
		}
		if !strings.Contains(err.Error(), "--filter-prefix") {
			t.Errorf("checkFilterPrefix(%q) = %q, want it to name --filter-prefix", p, err)
		}
	}
	if err := checkFilterPrefix("test"); err != nil {
		t.Errorf("checkFilterPrefix(\"test\") = %v, want nil", err)
	}
}

// TestTransformIsIdempotent checks that rerunning the example does not grow
// descriptions by another suffix each time, which would eventually exceed
// the field's max_length and make the upsert fail.
func TestTransformIsIdempotent(t *testing.T) {
	for _, desc := range []any{nil, "", "Main DC"} {
		row := map[string]any{"description": desc}
		transform(row)
		once := row["description"]
		transform(row)
		if row["description"] != once {
			t.Errorf("description %#v: second transform gave %q, want %q", desc, row["description"], once)
		}
	}
}

func TestTransformMarksRow(t *testing.T) {
	row := map[string]any{"description": "Main DC", "_internal": 1}
	transform(row)
	if row["description"] != "Main DC [ETL processed]" {
		t.Errorf("description = %q", row["description"])
	}
	if _, ok := row["_internal"]; ok {
		t.Error("internal field was not removed")
	}
	cf, _ := row["custom_field_data"].(map[string]any)
	if cf["etl_processed"] != true || cf["etl_source"] != "turbobulk-example" {
		t.Errorf("custom_field_data = %v", cf)
	}
}
