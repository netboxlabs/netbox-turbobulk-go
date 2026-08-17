package turbobulk

import (
	"context"
	"net/http"
	"testing"

	"github.com/netboxlabs/netbox-turbobulk-go/internal/testutil"
)

const siteSchemaJSON = `{
	"app_label": "dcim",
	"model_name": "site",
	"fields": [
		{"name":"id","type":"AutoField","primary_key":true,"nullable":false,"default":null},
		{"name":"name","type":"CharField","primary_key":false,"nullable":false,"default":null},
		{"name":"slug","type":"SlugField","primary_key":false,"nullable":false,"default":null},
		{"name":"status","type":"CharField","primary_key":false,"nullable":false,"default":"active"},
		{"name":"description","type":"TextField","primary_key":false,"nullable":true,"default":""}
	]
}`

func schemaServer(t *testing.T, body string) *Client {
	t.Helper()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(body))
	})
	return mustClient(t, srv.URL, "nbt_k.v")
}

func TestTemplateReturnsRequiredFieldsOnly(t *testing.T) {
	t.Parallel()
	c := schemaServer(t, siteSchemaJSON)

	tmpl, err := c.Template(context.Background(), "dcim.site")
	if err != nil {
		t.Fatalf("Template: %v", err)
	}
	for _, want := range []string{"name", "slug"} {
		if _, ok := tmpl[want]; !ok {
			t.Errorf("template missing required field %q", want)
		}
	}
	if _, ok := tmpl["id"]; ok {
		t.Error("template includes the primary key")
	}
	if _, ok := tmpl["description"]; ok {
		t.Error("template includes a nullable field with a default")
	}
	// status is non-nullable with a default, so rule 3 does not skip it.
	if got := tmpl["status"]; got != "active" {
		t.Errorf("template[status] = %v, want active", got)
	}
}

func TestTemplateWithOptionalFields(t *testing.T) {
	t.Parallel()
	c := schemaServer(t, siteSchemaJSON)

	tmpl, err := c.Template(context.Background(), "dcim.site", WithOptionalFields())
	if err != nil {
		t.Fatalf("Template: %v", err)
	}
	if _, ok := tmpl["description"]; !ok {
		t.Error("template missing description with WithOptionalFields")
	}
	if _, ok := tmpl["id"]; ok {
		t.Error("template includes the primary key even with WithOptionalFields")
	}
}

func TestTemplateForeignKeyGetsIDSuffix(t *testing.T) {
	t.Parallel()
	c := schemaServer(t, `{"fields":[
		{"name":"id","type":"AutoField","primary_key":true,"nullable":false,"default":null},
		{"name":"site","type":"ForeignKey","primary_key":false,"nullable":false,"default":null,"foreign_key":"dcim.site"},
		{"name":"tenant_id","type":"ForeignKey","primary_key":false,"nullable":false,"default":null,"foreign_key":"tenancy.tenant"}
	]}`)

	tmpl, err := c.Template(context.Background(), "dcim.device")
	if err != nil {
		t.Fatalf("Template: %v", err)
	}
	if _, ok := tmpl["site_id"]; !ok {
		t.Error("FK field site was not renamed to site_id")
	}
	if _, ok := tmpl["site"]; ok {
		t.Error("FK field kept its unsuffixed name")
	}
	if _, ok := tmpl["tenant_id"]; !ok {
		t.Error("already-suffixed FK tenant_id was lost")
	}
	if _, ok := tmpl["tenant_id_id"]; ok {
		t.Error("already-suffixed FK was double-suffixed")
	}
}

func TestTemplateDefaultsByFieldType(t *testing.T) {
	t.Parallel()
	c := schemaServer(t, `{"fields":[
		{"name":"name","type":"CharField","primary_key":false,"nullable":false,"default":null},
		{"name":"notes","type":"TextField","primary_key":false,"nullable":false,"default":null},
		{"name":"count","type":"IntegerField","primary_key":false,"nullable":false,"default":null},
		{"name":"big","type":"BigIntegerField","primary_key":false,"nullable":false,"default":null},
		{"name":"active","type":"BooleanField","primary_key":false,"nullable":false,"default":null},
		{"name":"data","type":"JSONField","primary_key":false,"nullable":false,"default":null},
		{"name":"rate","type":"DecimalField","primary_key":false,"nullable":false,"default":null},
		{"name":"score","type":"FloatField","primary_key":false,"nullable":false,"default":null},
		{"name":"when","type":"DateTimeField","primary_key":false,"nullable":false,"default":null}
	]}`)

	tmpl, err := c.Template(context.Background(), "test.model")
	if err != nil {
		t.Fatalf("Template: %v", err)
	}

	checks := []struct {
		field string
		want  any
	}{
		{"name", ""},
		{"notes", ""},
		{"count", 0},
		{"big", 0},
		{"active", false},
		{"rate", 0.0},
		{"score", 0.0},
		{"when", nil},
	}
	for _, ch := range checks {
		if got := tmpl[ch.field]; got != ch.want {
			t.Errorf("template[%q] = %#v, want %#v", ch.field, got, ch.want)
		}
	}
	m, ok := tmpl["data"].(map[string]any)
	if !ok || len(m) != 0 {
		t.Errorf("template[data] = %#v, want empty map[string]any", tmpl["data"])
	}
}

func TestModelsHitsCorrectPath(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[{"app_label":"dcim","model_name":"site","full_name":"dcim.site","db_table":"dcim_site","extra":1}]`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.Models(context.Background())
	if err != nil {
		t.Fatalf("Models: %v", err)
	}
	if p := srv.Last(t).Path; p != "/api/plugins/turbobulk/models/" {
		t.Errorf("path = %q", p)
	}
	if len(got) != 1 || got[0].ModelName != "site" {
		t.Fatalf("Models = %+v", got)
	}
	if _, ok := got[0].Raw["extra"]; !ok {
		t.Error("Raw did not retain the unmodeled field")
	}
}

func TestModelSchemaHitsCorrectPath(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(siteSchemaJSON))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.ModelSchema(context.Background(), "dcim.site")
	if err != nil {
		t.Fatalf("ModelSchema: %v", err)
	}
	if p := srv.Last(t).Path; p != "/api/plugins/turbobulk/models/dcim.site/" {
		t.Errorf("path = %q", p)
	}
	if len(got.Fields) != 5 {
		t.Errorf("len(Fields) = %d, want 5", len(got.Fields))
	}
}
