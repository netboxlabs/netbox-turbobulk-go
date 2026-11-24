//go:build e2e

package e2e

import (
	"errors"
	"strings"
	"testing"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
)

func TestModelsCatalog(t *testing.T) {
	env := newEnv(t)
	models, err := env.Client.Models(ctx(t))
	if err != nil {
		t.Fatalf("Models: %v", err)
	}
	if len(models) < 50 {
		t.Fatalf("got %d models, expected the full NetBox catalog", len(models))
	}
	byName := map[string]turbobulk.Model{}
	for _, m := range models {
		byName[m.FullName] = m
	}
	site, ok := byName["dcim.site"]
	if !ok || !site.Writable() || !site.SupportsTags || !site.SupportsCustomFields || site.DBTable != "dcim_site" {
		t.Errorf("dcim.site = %+v", site)
	}
	if token, ok := byName["users.token"]; !ok || !token.WriteDenied || token.Writable() {
		t.Errorf("users.token should be advertised as write-denied: %+v", token)
	}
	if pm, ok := byName["dcim.portmapping"]; !ok || !pm.ExportOnly || pm.Writable() {
		t.Errorf("dcim.portmapping should be export-only: %+v", pm)
	}
	for _, private := range []string{"dcim.cablepath", "extras.cachedvalue"} {
		if _, ok := byName[private]; ok {
			t.Errorf("private model %s is advertised", private)
		}
	}
}

func TestModelSchemaSite(t *testing.T) {
	env := newEnv(t)
	schema, err := env.Client.ModelSchema(ctx(t), "dcim.site")
	if err != nil {
		t.Fatalf("ModelSchema: %v", err)
	}
	if schema.FullName() != "dcim.site" || schema.PrimaryKeyField != "id" || schema.DBTable != "dcim_site" {
		t.Errorf("schema header = %+v", schema)
	}
	if !schema.SupportsTags || !schema.SupportsCustomFields || schema.WriteDenied {
		t.Errorf("capabilities = tags:%v cf:%v denied:%v", schema.SupportsTags, schema.SupportsCustomFields, schema.WriteDenied)
	}
	if schema.JSONLFormatVersion < 1 {
		t.Errorf("jsonl_format_version = %d", schema.JSONLFormatVersion)
	}
	var sawSlug bool
	for _, c := range schema.UniqueConstraints {
		if len(c) == 1 && c[0] == "slug" {
			sawSlug = true
		}
	}
	if !sawSlug {
		t.Errorf("unique_constraints = %v, want [slug]", schema.UniqueConstraints)
	}
	status := schema.Field("status")
	if status == nil || len(status.Choices) == 0 || status.ChoiceLabels["active"] == "" || status.JSONLType == "" {
		t.Errorf("status field = %+v", status)
	}
	region := schema.Field("region_id")
	if region == nil || !region.IsForeignKey() || *region.ForeignKey != "dcim.region" || !region.IsNullable() {
		t.Errorf("region_id = %+v", region)
	}
	if schema.Field("region") != nil {
		t.Error("foreign keys must be exposed under their _id column name only")
	}
	var tags bool
	for _, col := range schema.ExportOnlyColumns {
		if col.Name == "_tags" {
			tags = true
		}
	}
	if !tags {
		t.Errorf("export_only_columns = %+v, want _tags", schema.ExportOnlyColumns)
	}
}

func TestModelSchemaErrors(t *testing.T) {
	env := newEnv(t)
	_, err := env.Client.ModelSchema(ctx(t), "dcim.nosuchmodel")
	var apiErr *turbobulk.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorType != turbobulk.ErrorTypeModelNotFound || apiErr.StatusCode != 404 {
		t.Fatalf("unknown model: got %T %v", err, err)
	}
	if !strings.Contains(err.Error(), "dcim.nosuchmodel") {
		t.Errorf("message should name the model: %v", err)
	}
	// Private tables are hidden the same way.
	_, err = env.Client.ModelSchema(ctx(t), "dcim.cablepath")
	if !errors.As(err, &apiErr) || apiErr.ErrorType != turbobulk.ErrorTypeModelNotFound {
		t.Errorf("private model: got %v", err)
	}
	// Export-only models still resolve so exports can introspect them.
	schema, err := env.Client.ModelSchema(ctx(t), "dcim.portmapping")
	if err != nil {
		t.Fatalf("export-only schema: %v", err)
	}
	if schema.Field("front_port_id") == nil {
		t.Errorf("portmapping fields = %v", fieldNames(schema))
	}
}

func fieldNames(s *turbobulk.Schema) []string {
	out := make([]string, len(s.Fields))
	for i, f := range s.Fields {
		out[i] = f.ColumnName()
	}
	return out
}

func TestTemplate(t *testing.T) {
	env := newEnv(t)
	tmpl, err := env.Client.Template(ctx(t), "dcim.site", false)
	if err != nil {
		t.Fatalf("Template: %v", err)
	}
	for _, required := range []string{"name", "slug", "status"} {
		if !tmpl.Has(required) {
			t.Errorf("template lacks %s: %v", required, tmpl.Names())
		}
	}
	if tmpl.Has("id") {
		t.Error("template includes the primary key")
	}
	if status, _ := tmpl.Get("status"); status != "active" {
		t.Errorf("status example = %v, want the model default 'active'", status)
	}
	full, err := env.Client.Template(ctx(t), "dcim.site", true)
	if err != nil {
		t.Fatal(err)
	}
	// includeOptional adds fields that are nullable *and* defaulted; dcim.site
	// has none, so the two templates coincide. The superset property must hold.
	if full.Len() < tmpl.Len() {
		t.Errorf("optional template %v should extend %v", full.Names(), tmpl.Names())
	}
	for _, name := range tmpl.Names() {
		if !full.Has(name) {
			t.Errorf("optional template lacks %s", name)
		}
	}
	// The template is a valid row once filled in: round-trip it through a load.
	row := full.Map()
	name := env.name("tmpl")
	row["name"], row["slug"], row["status"] = name, name, "active"
	delete(row, "region_id")
	delete(row, "group_id")
	delete(row, "tenant_id")
	for k, v := range row {
		if v == nil {
			delete(row, k)
		}
	}
	env.cleanup(t, "/api/dcim/sites/", map[string][]string{"name": {name}})
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, []map[string]any{row}), ValidationMode: turbobulk.ValidationFull})
	if err != nil {
		t.Fatalf("loading the template row: %v (row=%v)", err, row)
	}
	if job.Data.RowsInserted != 1 {
		t.Errorf("rows_inserted = %d", job.Data.RowsInserted)
	}
}
