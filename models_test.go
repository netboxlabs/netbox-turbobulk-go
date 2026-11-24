package turbobulk

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

const siteSchemaJSON = `{"app_label":"dcim","model_name":"site","db_table":"dcim_site","verbose_name":"site","primary_key_field":"id",
 "unique_constraints":[["name"],["slug"]],"supports_custom_fields":true,"supports_tags":true,"write_denied":false,
 "export_only_columns":[{"name":"_tags","jsonl_type":"array","array_item_type":"string","jsonl_nullable":false,"description":"Tag slugs"}],
 "jsonl_format_version":1,
 "fields":[
  {"name":"id","type":"BigAutoField","db_type":"bigint","arrow_type":"int64","jsonl_type":"integer","nullable":false,"primary_key":true,"unique":true,"foreign_key":null,"choices":null,"max_length":null,"default":null},
  {"name":"name","type":"CharField","db_type":"varchar(100)","arrow_type":"string","jsonl_type":"string","nullable":false,"primary_key":false,"unique":true,"foreign_key":null,"choices":null,"max_length":100,"default":null},
  {"name":"status","type":"CharField","db_type":"varchar(50)","arrow_type":"string","jsonl_type":"string","nullable":false,"primary_key":false,"unique":false,"foreign_key":null,"choices":["planned","active"],"choice_labels":{"planned":"Planned","active":"Active"},"max_length":50,"default":"active"},
  {"name":"region","type":"ForeignKey","db_type":"bigint","arrow_type":"int64","jsonl_type":"integer","nullable":true,"jsonl_nullable":true,"primary_key":false,"unique":false,"foreign_key":"dcim.region","choices":null,"max_length":null,"default":null},
  {"name":"tenant","type":"ForeignKey","db_type":"bigint","arrow_type":"int64","jsonl_type":"integer","nullable":true,"primary_key":false,"unique":false,"foreign_key":"tenancy.tenant","choices":null,"max_length":null,"default":null},
  {"name":"description","type":"CharField","db_type":"varchar(200)","arrow_type":"string","jsonl_type":"string","nullable":true,"primary_key":false,"unique":false,"foreign_key":null,"choices":null,"max_length":200,"default":""},
  {"name":"custom_field_data","type":"JSONField","db_type":"jsonb","arrow_type":"string","jsonl_type":"object","nullable":false,"primary_key":false,"unique":false,"foreign_key":null,"choices":null,"max_length":null,"default":{}},
  {"name":"facility_count","type":"IntegerField","db_type":"integer","arrow_type":"int32","jsonl_type":"integer","nullable":false,"primary_key":false,"unique":false,"foreign_key":null,"choices":null,"max_length":null,"default":null},
  {"name":"active_flag","type":"BooleanField","db_type":"boolean","arrow_type":"bool","jsonl_type":"boolean","nullable":false,"primary_key":false,"unique":false,"foreign_key":null,"choices":null,"max_length":null,"default":null},
  {"name":"latitude","type":"DecimalField","db_type":"numeric(8,6)","arrow_type":"decimal128","jsonl_type":"number","nullable":false,"primary_key":false,"unique":false,"foreign_key":null,"choices":null,"max_length":null,"default":null},
  {"name":"time_zone","type":"TimeZoneField","db_type":"varchar(63)","arrow_type":"string","jsonl_type":"string","nullable":false,"primary_key":false,"unique":false,"foreign_key":null,"choices":null,"max_length":63,"default":null}
 ]}`

func TestModelsAndSchema(t *testing.T) {
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/plugins/turbobulk/models/":
			w.Write([]byte(`[{"app_label":"dcim","model_name":"site","full_name":"dcim.site","db_table":"dcim_site","verbose_name":"site","supports_custom_fields":true,"supports_tags":true,"export_only":false,"write_denied":false},
			{"app_label":"dcim","model_name":"portmapping","full_name":"dcim.portmapping","db_table":"dcim_portmapping","verbose_name":"port mapping","supports_custom_fields":false,"supports_tags":false,"export_only":true,"write_denied":false},
			{"app_label":"users","model_name":"token","full_name":"users.token","db_table":"users_token","verbose_name":"token","supports_custom_fields":false,"supports_tags":false,"export_only":false,"write_denied":true}]`))
		case "/api/plugins/turbobulk/models/dcim.site/":
			w.Write([]byte(siteSchemaJSON))
		case "/api/plugins/turbobulk/models/dcim.private/":
			// Real servers answer 404 without an error_type on the detail endpoint.
			w.WriteHeader(404)
			w.Write([]byte(`{"error":"Model not found: dcim.private"}`))
		default:
			w.WriteHeader(400)
			w.Write([]byte(`{"error":"Model not found: nope.nope","error_type":"model_not_found"}`))
		}
	}))
	models, err := client.Models(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(models) != 3 || !models[0].Writable() || models[1].Writable() || !models[1].ExportOnly || models[2].Writable() || !models[2].WriteDenied {
		t.Errorf("models = %+v", models)
	}

	schema, err := client.ModelSchema(context.Background(), "dcim.site")
	if err != nil {
		t.Fatal(err)
	}
	if schema.FullName() != "dcim.site" || schema.JSONLFormatVersion != 1 || len(schema.ExportOnlyColumns) != 1 || schema.ExportOnlyColumns[0].Name != "_tags" {
		t.Errorf("schema = %+v", schema)
	}
	status := schema.Field("status")
	if status == nil || len(status.Choices) != 2 || status.ChoiceLabels["active"] != "Active" || status.JSONLType != "string" {
		t.Errorf("status field = %+v", status)
	}
	region := schema.Field("region_id")
	if region == nil || !region.IsForeignKey() || region.ColumnName() != "region_id" || *region.ForeignKey != "dcim.region" || region.Required() {
		t.Errorf("region field = %+v", region)
	}
	if name := schema.Field("name"); name == nil || !name.Required() || name.MaxLength == nil || *name.MaxLength != 100 {
		t.Errorf("name field = %+v", name)
	}
	if !json.Valid(schema.Raw) || !json.Valid(schema.Fields[0].Raw) {
		t.Error("Raw not retained")
	}

	_, err = client.ModelSchema(context.Background(), "nope.nope")
	var apiErr *APIError
	if !asAPIError(err, &apiErr) || apiErr.ErrorType != ErrorTypeModelNotFound {
		t.Fatalf("got %v", err)
	}
	_, err = client.ModelSchema(context.Background(), "dcim.private")
	if !asAPIError(err, &apiErr) || apiErr.StatusCode != 404 || apiErr.ErrorType != ErrorTypeModelNotFound {
		t.Fatalf("untyped 404: got %v", err)
	}
	if _, err := client.ModelSchema(context.Background(), ""); err == nil {
		t.Error("empty model accepted")
	}
}

func asAPIError(err error, target **APIError) bool {
	return errors.As(err, target)
}

func TestTemplateMatchesPythonClient(t *testing.T) {
	var schema Schema
	if err := json.Unmarshal([]byte(siteSchemaJSON), &schema); err != nil {
		t.Fatal(err)
	}
	tmpl := schema.Template(false)
	// Required: name, status(default kept), region_id? region is nullable w/o default -> included (matches Python),
	// tenant_id likewise, description skipped (nullable+default), custom_field_data has default (not nullable -> kept).
	wantNames := []string{"name", "status", "region_id", "tenant_id", "custom_field_data", "facility_count", "active_flag", "latitude", "time_zone"}
	if got := tmpl.Names(); strings.Join(got, ",") != strings.Join(wantNames, ",") {
		t.Errorf("names = %v, want %v", got, wantNames)
	}
	if tmpl.Has("id") {
		t.Error("primary key must be omitted")
	}
	checks := map[string]any{"name": "", "status": "active", "facility_count": 0, "active_flag": false, "latitude": 0.0, "time_zone": nil}
	for name, want := range checks {
		got, ok := tmpl.Get(name)
		if !ok {
			t.Errorf("missing %s", name)
			continue
		}
		if !equalExample(got, want) {
			t.Errorf("%s = %#v, want %#v", name, got, want)
		}
	}
	if cf, _ := tmpl.Get("custom_field_data"); len(cf.(map[string]any)) != 0 {
		t.Errorf("custom_field_data = %#v", cf)
	}
	if region, ok := tmpl.Get("region_id"); !ok || region != nil {
		t.Errorf("region_id = %#v", region)
	}

	withOptional := schema.Template(true)
	if !withOptional.Has("description") || withOptional.Len() != tmpl.Len()+1 {
		t.Errorf("optional names = %v", withOptional.Names())
	}

	encoded, err := json.Marshal(tmpl)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(encoded), `{"name":"","status":"active","region_id":null`) {
		t.Errorf("ordered JSON = %s", encoded)
	}
	if m := tmpl.Map(); len(m) != tmpl.Len() {
		t.Error("Map size")
	}
}

func equalExample(got, want any) bool {
	switch w := want.(type) {
	case nil:
		return got == nil
	case string:
		g, ok := got.(string)
		return ok && g == w
	case int:
		switch g := got.(type) {
		case int:
			return g == w
		case float64:
			return g == float64(w)
		}
		return false
	case float64:
		g, ok := got.(float64)
		return ok && g == w
	case bool:
		g, ok := got.(bool)
		return ok && g == w
	}
	return false
}

func TestRESTHelpers(t *testing.T) {
	var seenOffsets []string
	client, server := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/dcim/sites/":
			offset := r.URL.Query().Get("offset")
			seenOffsets = append(seenOffsets, offset)
			if r.URL.Query().Get("limit") != "2" {
				t.Errorf("limit = %s", r.URL.Query().Get("limit"))
			}
			switch offset {
			case "":
				w.Write([]byte(`{"count":5,"next":"` + "http://" + r.Host + `/api/dcim/sites/?limit=2&offset=2","results":[{"id":1,"name":"a"},{"id":2,"name":"b"}]}`))
			case "2":
				w.Write([]byte(`{"count":5,"next":"/api/dcim/sites/?limit=2&offset=4","results":[{"id":3,"name":"c"},{"id":4,"name":"d"}]}`))
			default:
				w.Write([]byte(`{"count":5,"next":null,"results":[{"id":5,"name":"e"}]}`))
			}
		case "/api/core/object-types/":
			switch r.URL.Query().Get("model") {
			case "interface":
				w.Write([]byte(`{"results":[{"id":37,"app_label":"dcim","model":"interface"}]}`))
			case "ignored":
				w.Write([]byte(`{"results":[{"id":1,"app_label":"admin","model":"logentry"},{"id":2,"app_label":"auth","model":"group"}]}`))
			default:
				w.Write([]byte(`{"results":[]}`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	_ = server

	type site struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	}
	params := url.Values{"limit": {"2"}, "status": {"active"}}
	sites, err := RESTList[site](context.Background(), client, "/api/dcim/sites/", params)
	if err != nil {
		t.Fatal(err)
	}
	if len(sites) != 5 || sites[4].Name != "e" || strings.Join(seenOffsets, ",") != ",2,4" {
		t.Errorf("sites=%v offsets=%v", sites, seenOffsets)
	}
	if params.Get("offset") != "" {
		t.Error("caller's params were mutated")
	}

	var page map[string]any
	if err := client.RESTGet(context.Background(), "api/dcim/sites/", url.Values{"limit": {"2"}}, &page); err != nil {
		t.Fatal(err)
	}
	if page["count"] != float64(5) {
		t.Errorf("page = %v", page)
	}

	id, err := client.ObjectTypeID(context.Background(), "dcim", "interface")
	if err != nil || id != 37 {
		t.Errorf("ObjectTypeID = %d %v", id, err)
	}
	if _, err := client.ObjectTypeID(context.Background(), "dcim", "nope"); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Errorf("missing type: %v", err)
	}
	if _, err := client.ObjectTypeID(context.Background(), "dcim", "ignored"); err == nil || !strings.Contains(err.Error(), "ignored the filter") {
		t.Errorf("unfiltered response accepted: %v", err)
	}
}

func TestRESTGetAllRefusesBrokenPagination(t *testing.T) {
	for name, next := range map[string]string{
		"no offset":       `"/api/dcim/sites/?limit=1000"`,
		"repeated offset": `"/api/dcim/sites/?limit=1000&offset=0"`,
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Write([]byte(`{"count":2,"next":` + next + `,"results":[{"id":1}]}`))
			}))
			_, err := client.RESTGetAll(context.Background(), "/api/dcim/sites/", url.Values{"offset": {"0"}})
			if err == nil {
				t.Fatal("broken pagination returned a partial result")
			}
		})
	}
}

func TestRESTPostAndDelete(t *testing.T) {
	var deleted string
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/extras/tags/":
			if r.Header.Get("Content-Type") != "application/json" {
				t.Errorf("content type = %q", r.Header.Get("Content-Type"))
			}
			var body map[string]any
			json.NewDecoder(r.Body).Decode(&body)
			if body["slug"] != "x" {
				t.Errorf("body = %v", body)
			}
			w.WriteHeader(http.StatusCreated)
			w.Write([]byte(`{"id":7,"slug":"x"}`))
		case r.Method == http.MethodPost:
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"slug":["tag with this slug already exists."]}`))
		case r.Method == http.MethodDelete:
			body, _ := io.ReadAll(r.Body)
			deleted = string(body)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	var created struct {
		ID int `json:"id"`
	}
	if err := client.RESTPost(context.Background(), "/api/extras/tags/", map[string]any{"name": "x", "slug": "x"}, &created); err != nil || created.ID != 7 {
		t.Fatalf("RESTPost: %v %+v", err, created)
	}
	err := client.RESTPost(context.Background(), "/api/dcim/sites/", map[string]any{"slug": "dup"}, nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusBadRequest || !strings.Contains(apiErr.Message, "slug") {
		t.Fatalf("RESTPost error: %v", err)
	}
	if err := client.RESTDelete(context.Background(), "/api/dcim/sites/", []map[string]int{{"id": 1}, {"id": 2}}); err != nil {
		t.Fatalf("RESTDelete: %v", err)
	}
	if deleted != `[{"id":1},{"id":2}]` {
		t.Errorf("delete body = %s", deleted)
	}
	if err := client.RESTPost(context.Background(), "", nil, nil); err == nil {
		t.Error("empty endpoint accepted")
	}
}
