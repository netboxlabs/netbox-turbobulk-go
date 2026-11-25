//go:build e2e

package e2e

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/parquet"
)

func TestLoadInsertWithTagsAndCustomFields(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("insert")
	env.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})

	const count = 25
	rows := make([]siteRow, 0, count)
	for i := 1; i <= count; i++ {
		name := fmt.Sprintf("%s-%03d", prefix, i)
		rows = append(rows, siteRow{
			Name: name, Slug: name, Status: "active", Description: "created by the Go client e2e suite",
			CustomFieldData: map[string]any{env.Fixtures.CustomField: "turbobulk-go-e2e"},
			Tags:            []string{env.Fixtures.TagSlug},
		})
	}
	var events []turbobulk.ProgressEvent
	var statuses []turbobulk.JobStatus
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{
		Model:    "dcim.site",
		DataPath: writeRows(t, rows),
		Progress: func(p turbobulk.Progress) {
			events = append(events, p.Event)
			if p.Event == turbobulk.EventStatusChange {
				statuses = append(statuses, p.Status)
			}
		},
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if job.Status != turbobulk.JobCompleted || job.Data.RowsInserted != count || job.Data.RowsProcessed != count {
		t.Errorf("job = %s data=%s", job.Status, job.Data.Raw)
	}
	if job.Data.TagsProcessed != count {
		t.Errorf("tags_processed = %d, want %d", job.Data.TagsProcessed, count)
	}
	if job.Data.ChangelogsCreated != count {
		t.Errorf("changelogs_created = %d, want %d (server default create_changelogs=true)", job.Data.ChangelogsCreated, count)
	}
	if job.Duration() <= 0 || job.Completed == nil || job.User == "" {
		t.Errorf("job metadata: duration=%v completed=%v user=%q", job.Duration(), job.Completed, job.User)
	}
	if len(events) == 0 || events[0] != turbobulk.EventSubmitted || events[len(events)-1] != turbobulk.EventCompleted {
		t.Errorf("events = %v", events)
	}

	sites := env.restList(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})
	if len(sites) != count {
		t.Fatalf("NetBox has %d sites, want %d", len(sites), count)
	}
	sample := sites[0]
	if sample.Description != "created by the Go client e2e suite" {
		t.Errorf("description = %q", sample.Description)
	}
	if got := sample.CustomFields[env.Fixtures.CustomField]; got != "turbobulk-go-e2e" {
		t.Errorf("custom field = %v", got)
	}
	if len(sample.Tags) != 1 || sample.Tags[0].Slug != env.Fixtures.TagSlug {
		t.Errorf("tags = %+v", sample.Tags)
	}
	// The default create_changelogs=true produced an ObjectChange per row.
	if n := env.restCount(t, "/api/core/object-changes/", url.Values{"changed_object_id": {fmt.Sprint(sample.ID)}, "changed_object_type": {"dcim.site"}}); n != 1 {
		t.Errorf("object changes for %s = %d, want 1", sample.Name, n)
	}
}

func TestLoadUpsertByPrimaryKey(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("upsert-pk")
	sites := env.createSites(t, prefix, 10)
	updates := make([]siteRow, 0, len(sites))
	for _, s := range sites {
		id := s.ID
		updates = append(updates, siteRow{ID: &id, Name: s.Name, Slug: s.Slug, Status: "planned", Description: "after"})
	}
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{
		Model: "dcim.site", DataPath: writeRows(t, updates), Mode: turbobulk.ModeUpsert, ConflictFields: []string{"id"},
	})
	if err != nil {
		t.Fatalf("Load(upsert): %v", err)
	}
	if job.Data.RowsUpdated != 10 || job.Data.RowsInserted != 0 || job.Data.Mode != "upsert" {
		t.Errorf("data = %s", job.Data.Raw)
	}
	for _, s := range env.restList(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}}) {
		if s.Description != "after" {
			t.Errorf("%s description = %q", s.Name, s.Description)
		}
	}
	if n := env.restCount(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}}); n != 10 {
		t.Errorf("site count = %d after upsert", n)
	}
}

func TestLoadUpsertByNaturalKey(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("upsert-slug")
	env.createSites(t, prefix, 1)
	first, second := prefix+"-001", prefix+"-002"
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{
		Model: "dcim.site",
		DataPath: writeRows(t, []siteRow{
			{Name: first, Slug: first, Status: "active", Description: "after"},
			{Name: second, Slug: second, Status: "active", Description: "new"},
		}),
		Mode: turbobulk.ModeUpsert, ConflictFields: []string{"slug"},
	})
	if err != nil {
		t.Fatalf("Load(upsert): %v", err)
	}
	if job.Data.RowsUpdated != 1 || job.Data.RowsInserted != 1 {
		t.Errorf("inserted/updated = %d/%d", job.Data.RowsInserted, job.Data.RowsUpdated)
	}
	got := map[string]string{}
	for _, s := range env.restList(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}}) {
		got[s.Slug] = s.Description
	}
	if got[first] != "after" || got[second] != "new" {
		t.Errorf("descriptions = %v", got)
	}
}

func TestLoadUpsertByNamedConstraint(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("constraint")
	site := env.createSites(t, prefix, 1)[0]
	env.cleanup(t, "/api/dcim/devices/", url.Values{"name__isw": {prefix}})
	dev := deviceRow{Name: prefix + "-dev", DeviceTypeID: env.Fixtures.DeviceTypeID, RoleID: env.Fixtures.RoleID, SiteID: site.ID, Status: "active", Serial: "v1"}
	if _, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.device", DataPath: writeRows(t, []deviceRow{dev})}); err != nil {
		t.Fatalf("insert device: %v", err)
	}
	dev.Serial = "v2"
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{
		Model: "dcim.device", DataPath: writeRows(t, []deviceRow{dev}), Mode: turbobulk.ModeUpsert,
		ConflictConstraint: "dcim_device_unique_name_site_tenant",
	})
	if err != nil {
		t.Fatalf("upsert via constraint: %v", err)
	}
	if job.Data.RowsUpdated != 1 || job.Data.RowsInserted != 0 {
		t.Errorf("data = %s", job.Data.Raw)
	}
	devices := env.restList(t, "/api/dcim/devices/", url.Values{"name__isw": {prefix}})
	if len(devices) != 1 || devices[0].Serial != "v2" {
		t.Errorf("devices = %+v", devices)
	}
}

func TestLoadInsertDuplicateFailsWithUniqueError(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("dup")
	site := env.createSites(t, prefix, 1)[0]
	_, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, []siteRow{{Name: site.Name, Slug: site.Slug, Status: "active"}})})
	var jobErr *turbobulk.JobFailedError
	if !errors.As(err, &jobErr) || !errors.Is(err, turbobulk.ErrJobFailed) {
		t.Fatalf("got %T %v", err, err)
	}
	if jobErr.ErrorType() != turbobulk.ErrorTypeUnique {
		t.Errorf("error_type = %q, want unique; issue=%v", jobErr.ErrorType(), jobErr.Issue())
	}
	if !strings.Contains(strings.ToLower(err.Error()), "upsert") {
		t.Errorf("error should suggest upsert mode: %v", err)
	}
}

func TestDryRunValidAndInvalid(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("dryrun")
	env.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})

	ok, err := env.Client.Validate(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, []siteRow{
		{Name: prefix + "-1", Slug: prefix + "-1", Status: "active"},
		{Name: prefix + "-2", Slug: prefix + "-2", Status: "active"},
	})})
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if !ok.Valid || ok.Rows != 2 || len(ok.Errors) != 0 || ok.Err() != nil || ok.Job == nil || !ok.Job.DryRun && !ok.Job.Data.DryRun {
		t.Errorf("valid dry run = %+v", ok)
	}
	if n := env.restCount(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}}); n != 0 {
		t.Fatalf("dry run wrote %d sites", n)
	}

	// A dangling foreign key is caught by the pre-merge FK check.
	bad := 2_000_000_000
	invalid, err := env.Client.Validate(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, []siteRow{
		{Name: prefix + "-3", Slug: prefix + "-3", Status: "active", RegionID: &bad},
	})})
	if err != nil {
		t.Fatalf("Validate(invalid): %v", err)
	}
	if invalid.Valid || len(invalid.Errors) == 0 {
		t.Fatalf("invalid dry run reported valid: %+v raw=%s", invalid, invalid.Job.Data.Raw)
	}
	issue := invalid.Errors[0]
	if issue.ErrorType != turbobulk.ErrorTypeForeignKey || issue.Message == "" {
		t.Errorf("issue = %+v", issue)
	}
	verr := invalid.Err()
	var validation *turbobulk.ValidationError
	if !errors.As(verr, &validation) || !errors.Is(verr, turbobulk.ErrValidation) || !strings.Contains(verr.Error(), "dcim.site") {
		t.Errorf("Err() = %T %v", verr, verr)
	}
	// Load with DryRun set behaves the same but hands back the raw job.
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DryRun: true, DataPath: writeRows(t, []siteRow{{Name: prefix + "-3", Slug: prefix + "-3", Status: "active", RegionID: &bad}})})
	if err != nil {
		t.Fatalf("Load(dry run): %v", err)
	}
	if result, ok := job.DryRunResult(); !ok || result.Valid || job.ValidationError() == nil {
		t.Errorf("DryRunResult = %+v ok=%v", result, ok)
	}
}

func TestDryRunIPAMPreValidationRules(t *testing.T) {
	env := newEnv(t)
	desc := env.name("ipam-pre")
	env.cleanup(t, "/api/ipam/prefixes/", url.Values{"description__isw": {desc}})
	env.cleanup(t, "/api/ipam/ip-addresses/", url.Values{"description__isw": {desc}})

	// A prefix with host bits set is rejected by PostgreSQL's cidr type at COPY
	// time, before any rule runs; a dry run still reports it as invalid data.
	hostBits := strings.Replace(env.subnet(t, 1), ".0/24", ".5/24", 1)
	result, err := env.Client.Validate(ctx(t), turbobulk.LoadRequest{Model: "ipam.prefix", DataPath: writeRows(t, []map[string]any{
		{"prefix": hostBits, "status": "active", "description": desc},
		{"prefix": env.subnet(t, 2), "status": "active", "description": desc},
	})})
	if err != nil {
		t.Fatalf("Validate(prefix): %v", err)
	}
	if result.Valid || len(result.Errors) == 0 || !strings.Contains(result.Err().Error(), "cidr") {
		t.Errorf("prefix validation = %+v raw=%s", result, result.Job.Data.Raw)
	}
	if n := env.restCount(t, "/api/ipam/prefixes/", url.Values{"description__isw": {desc}}); n != 0 {
		t.Errorf("dry run created %d prefixes", n)
	}

	// Network/broadcast and in-batch duplicate addresses are pre-validation
	// rule violations, flattened into one Issue per offending row.

	addresses, err := env.Client.Validate(ctx(t), turbobulk.LoadRequest{Model: "ipam.ipaddress", DataPath: writeRows(t, []map[string]any{
		{"address": env.subnet(t, 3), "status": "active", "description": desc},
		{"address": env.address(t, 3, 10), "status": "active", "description": desc},
		{"address": env.address(t, 3, 10), "status": "active", "description": desc},
	})})
	if err != nil {
		t.Fatalf("Validate(ipaddress): %v", err)
	}
	if addresses.Valid || len(addresses.Errors) != 2 {
		t.Fatalf("ipaddress validation = %+v raw=%s", addresses, addresses.Job.Data.Raw)
	}
	byRow := map[string]turbobulk.Issue{}
	for _, e := range addresses.Errors {
		byRow[e.Row] = e
	}
	if e := byRow["1"]; e.Rule != "ipaddress_network_broadcast" || !strings.Contains(e.Message, "network address") || e.Severity != "error" || e.ErrorType != turbobulk.ErrorTypePreValidation {
		t.Errorf("row 1 = %+v", e)
	}
	if e := byRow["3"]; e.Rule != "ipaddress_vrf_uniqueness" || !strings.Contains(e.Message, "Duplicate") {
		t.Errorf("row 3 = %+v", e)
	}
	if msg := addresses.Err().Error(); !strings.Contains(msg, "row 1:") || !strings.Contains(msg, "Duplicate IP") {
		t.Errorf("ValidationError = %s", msg)
	}
	if n := env.restCount(t, "/api/ipam/ip-addresses/", url.Values{"description__isw": {desc}}); n != 0 {
		t.Errorf("dry run created %d addresses", n)
	}
}

func TestLoadValidationModes(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("vmode")
	env.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})

	// Full validation on a real load runs Django full_clean() after the merge
	// and reports the outcome.
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{
		Model: "dcim.site", ValidationMode: turbobulk.ValidationFull, CreateChangelogs: turbobulk.Bool(false),
		DataPath: writeRows(t, []siteRow{{Name: prefix + "-1", Slug: prefix + "-1", Status: "active"}}),
	})
	if err != nil {
		t.Fatalf("Load(full): %v", err)
	}
	if !strings.Contains(string(job.Data.FullValidation), `"passed": true`) && !strings.Contains(string(job.Data.FullValidation), `"passed":true`) {
		t.Errorf("full_validation = %s", job.Data.FullValidation)
	}
	site := env.restList(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})[0]

	// An invalid choice value is accepted by the database but rejected by full
	// validation, which rolls the whole load back.
	id := site.ID
	_, err = env.Client.Load(ctx(t), turbobulk.LoadRequest{
		Model: "dcim.site", Mode: turbobulk.ModeUpsert, ConflictFields: []string{"id"}, ValidationMode: turbobulk.ValidationFull, CreateChangelogs: turbobulk.Bool(false),
		DataPath: writeRows(t, []siteRow{{ID: &id, Name: site.Name, Slug: site.Slug, Status: "not-a-status"}}),
	})
	var jobErr *turbobulk.JobFailedError
	if !errors.As(err, &jobErr) || !strings.Contains(err.Error(), "Full validation failed") {
		t.Fatalf("full validation of an invalid choice: got %T %v", err, err)
	}
	if after := env.restList(t, "/api/dcim/sites/", url.Values{"id": {fmt.Sprint(id)}}); len(after) != 1 || fmt.Sprint(after[0].Status) == "<nil>" {
		t.Errorf("site status after rolled-back load = %v", after[0].Status)
	}

	// Validation findings in a dry run come from the pre-validation rules only;
	// full validation needs merged rows, so the server skips it for dry runs.
	// (Full validation is also a no-op for inserts today: TRB-49.)
	dry, err := env.Client.Validate(ctx(t), turbobulk.LoadRequest{
		Model: "dcim.site", ValidationMode: turbobulk.ValidationFull,
		DataPath: writeRows(t, []siteRow{{Name: prefix + "-2", Slug: prefix + "-2", Status: "not-a-status"}}),
	})
	if err != nil {
		t.Fatalf("Validate(full): %v", err)
	}
	if !dry.Valid {
		t.Logf("server now applies full validation to dry runs: %s", dry.Job.Data.Raw)
	}

	// None skips the rules entirely but still reports the row count.
	none, err := env.Client.Validate(ctx(t), turbobulk.LoadRequest{
		Model: "dcim.site", ValidationMode: turbobulk.ValidationNone,
		DataPath: writeRows(t, []siteRow{{Name: prefix + "-3", Slug: prefix + "-3", Status: "active"}}),
	})
	if err != nil {
		t.Fatalf("Validate(none): %v", err)
	}
	if !none.Valid || none.Rows != 1 {
		t.Errorf("none = %+v", none)
	}
}

func TestLoadFromReadersAndParquet(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("stream")
	env.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})

	// Plain JSONL from an in-memory reader (unknown length: chunked upload).
	var plain bytes.Buffer
	w := turbobulk.NewJSONLWriter(&plain)
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("%s-plain-%d", prefix, i)
		w.Encode(siteRow{Name: name, Slug: name, Status: "active"})
	}
	w.Close()
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", Data: &plain, Filename: "sites.jsonl"})
	if err != nil {
		t.Fatalf("Load(plain reader): %v", err)
	}
	if job.Data.RowsInserted != 5 {
		t.Errorf("plain: rows_inserted = %d", job.Data.RowsInserted)
	}

	// Gzipped JSONL from a reader, explicit format.
	var gz bytes.Buffer
	gzw := gzip.NewWriter(&gz)
	jw := turbobulk.NewJSONLWriter(gzw)
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("%s-gz-%d", prefix, i)
		jw.Encode(siteRow{Name: name, Slug: name, Status: "active"})
	}
	jw.Close()
	gzw.Close()
	job, err = env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", Data: bytes.NewReader(gz.Bytes()), Filename: "sites.jsonl.gz", Format: turbobulk.FormatJSONL})
	if err != nil {
		t.Fatalf("Load(gzip reader): %v", err)
	}
	if job.Data.RowsInserted != 5 {
		t.Errorf("gzip: rows_inserted = %d", job.Data.RowsInserted)
	}

	// Parquet written with the companion module, including tags and custom fields.
	type pqSite struct {
		Name            string   `parquet:"name"`
		Slug            string   `parquet:"slug"`
		Status          string   `parquet:"status"`
		Description     string   `parquet:"description"`
		CustomFieldData string   `parquet:"custom_field_data"`
		Tags            []string `parquet:"_tags,list"`
	}
	rows := make([]pqSite, 0, 7)
	for i := 1; i <= 7; i++ {
		name := fmt.Sprintf("%s-pq-%d", prefix, i)
		rows = append(rows, pqSite{Name: name, Slug: name, Status: "planned", Description: "parquet", CustomFieldData: fmt.Sprintf(`{"%s":"parquet"}`, env.Fixtures.CustomField), Tags: []string{env.Fixtures.TagSlug}})
	}
	path := t.TempDir() + "/sites.parquet"
	if err := parquet.WriteFile(path, rows); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	job, err = env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: path})
	if err != nil {
		t.Fatalf("Load(parquet): %v", err)
	}
	if job.Data.RowsInserted != 7 || job.Data.TagsProcessed != 7 {
		t.Errorf("parquet: data = %s", job.Data.Raw)
	}
	sites := env.restList(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix + "-pq"}})
	if len(sites) != 7 {
		t.Fatalf("parquet sites = %d", len(sites))
	}
	if sites[0].Description != "parquet" || sites[0].CustomFields[env.Fixtures.CustomField] != "parquet" || len(sites[0].Tags) != 1 {
		t.Errorf("parquet row = %+v", sites[0])
	}
	if n := env.restCount(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}}); n != 17 {
		t.Errorf("total sites = %d, want 17", n)
	}
}

func TestLoadMalformedFileFailsJob(t *testing.T) {
	env := newEnv(t)
	_, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{
		Model: "dcim.site", Data: strings.NewReader("{\"name\": \"ok\"}\nthis is not json\n"), Filename: "broken.jsonl",
	})
	var jobErr *turbobulk.JobFailedError
	if !errors.As(err, &jobErr) {
		t.Fatalf("got %T %v", err, err)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "json") {
		t.Errorf("error should mention JSON: %v", err)
	}
	// NetBox marks a job that raised as "errored"; TurboBulk's own handled
	// failures are "failed". Both are failures to the client.
	if jobErr.Job == nil || !jobErr.Job.Status.IsFailure() || jobErr.Job.Error == "" {
		t.Errorf("job = %+v", jobErr.Job)
	}
}

func TestLoadRequestRejections(t *testing.T) {
	env := newEnv(t)
	rows := writeRows(t, []siteRow{{Name: "x", Slug: "x", Status: "active"}})
	var apiErr *turbobulk.APIError

	_, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.nosuch", DataPath: rows})
	if !errors.As(err, &apiErr) || apiErr.ErrorType != turbobulk.ErrorTypeModelNotFound {
		t.Errorf("unknown model: %v", err)
	}
	_, err = env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "users.token", DataPath: writeRows(t, []map[string]any{{"user_id": 1, "key": "x"}})})
	if !errors.As(err, &apiErr) || apiErr.ErrorType != turbobulk.ErrorTypeModelWriteDenied {
		t.Errorf("write-denied model: %v", err)
	}
	_, err = env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.portmapping", DataPath: writeRows(t, []map[string]any{{"front_port_id": 1}})})
	if !errors.As(err, &apiErr) || (apiErr.ErrorType != turbobulk.ErrorTypeModelExportOnly && apiErr.ErrorType != turbobulk.ErrorTypeModelWriteDenied) {
		t.Errorf("export-only model: %v", err)
	}
	_, err = env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: rows, Branch: env.name("no-such-branch")})
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 400 || !strings.Contains(err.Error(), "branch") {
		t.Errorf("unknown branch: %v", err)
	}
}

func TestLoadChangelogAndEventControls(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("flags")
	env.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{
		Model: "dcim.site", DataPath: writeRows(t, []siteRow{{Name: prefix + "-1", Slug: prefix + "-1", Status: "active"}}),
		CreateChangelogs: turbobulk.Bool(false), DispatchEvents: turbobulk.Bool(false),
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if job.Data.ChangelogsCreated != 0 {
		t.Errorf("changelogs_created = %d with create_changelogs=false", job.Data.ChangelogsCreated)
	}
	if job.Data.EventDispatchJobID != "" {
		t.Errorf("event dispatch job %q enqueued with dispatch_events=false", job.Data.EventDispatchJobID)
	}
	site := env.restList(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})[0]
	if n := env.restCount(t, "/api/core/object-changes/", url.Values{"changed_object_id": {fmt.Sprint(site.ID)}, "changed_object_type": {"dcim.site"}}); n != 0 {
		t.Errorf("object changes = %d, want 0", n)
	}
}

func TestLoadPostHooksAndSaveHooks(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("hooks")
	site := env.createSites(t, prefix, 1)[0]
	// Cleanups run last-registered first: devices before racks before locations.
	env.cleanup(t, "/api/dcim/locations/", url.Values{"name__isw": {prefix}})
	env.cleanup(t, "/api/dcim/racks/", url.Values{"name__isw": {prefix}})
	env.cleanup(t, "/api/dcim/devices/", url.Values{"name__isw": {prefix}})

	locationID, err := createREST(ctx(t), "/api/dcim/locations/", map[string]any{"name": prefix + "-loc", "slug": prefix + "-loc", "site": site.ID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.rack", DataPath: writeRows(t, []map[string]any{{"name": prefix + "-rack", "site_id": site.ID, "location_id": locationID, "status": "active", "u_height": 42, "width": 19}})}); err != nil {
		t.Fatalf("rack: %v", err)
	}
	rack := env.restList(t, "/api/dcim/racks/", url.Values{"name__isw": {prefix}})[0]

	// apply_save_hooks replicates Device.save(): location is derived from the rack.
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{
		Model: "dcim.device", ApplySaveHooks: turbobulk.Bool(true),
		PostHooks: map[string]bool{turbobulk.HookRebuildSearchIndex: true, turbobulk.HookFixDenormalized: false},
		DataPath:  writeRows(t, []deviceRow{{Name: prefix + "-dev", DeviceTypeID: env.Fixtures.DeviceTypeID, RoleID: env.Fixtures.RoleID, SiteID: site.ID, Status: "active", RackID: &rack.ID}}),
	})
	if err != nil {
		t.Fatalf("Load(device): %v", err)
	}
	if job.Data.SaveHooksApplied < 1 {
		t.Errorf("save_hooks_applied = %d: %s", job.Data.SaveHooksApplied, job.Data.Raw)
	}
	if job.Data.PostHooks == nil {
		t.Fatalf("post_hooks missing from %s", job.Data.Raw)
	}
	if hook, ok := job.Data.PostHooks[turbobulk.HookRebuildSearchIndex]; !ok || !hook.Success {
		t.Errorf("rebuild_search_index = %+v (all: %v)", hook, job.Data.PostHooks)
	}
	if hook, ok := job.Data.PostHooks[turbobulk.HookFixDenormalized]; ok && hook.Success && !hook.Skipped {
		t.Errorf("fix_denormalized ran although disabled: %+v", hook)
	}
	dev := env.restList(t, "/api/dcim/devices/", url.Values{"name__isw": {prefix}})[0]
	if dev.Location == nil || dev.Location.ID != locationID {
		t.Errorf("device location = %+v, want %d derived from the rack", dev.Location, locationID)
	}
}

func TestLoadNoWaitThenWaitAndGetJob(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("nowait")
	env.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})
	rows := make([]siteRow, 0, 60)
	for i := 1; i <= 60; i++ {
		name := fmt.Sprintf("%s-%03d", prefix, i)
		rows = append(rows, siteRow{Name: name, Slug: name, Status: "active"})
	}
	submitted, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, rows), NoWait: true})
	if err != nil {
		t.Fatalf("Load(NoWait): %v", err)
	}
	if submitted.JobID == "" || submitted.Status.IsTerminal() || submitted.StatusURL == "" {
		t.Fatalf("submitted = %+v", submitted)
	}
	var seen []turbobulk.JobStatus
	started := time.Now()
	job, err := env.Client.WaitForJob(ctx(t), submitted.JobID, turbobulk.WaitOptions{
		PollInterval: 200 * time.Millisecond,
		Progress: func(p turbobulk.Progress) {
			t.Logf("%7.3fs %-14s %s %s", time.Since(started).Seconds(), p.Event, p.Status, p.Message)
			if p.Event == turbobulk.EventStatusChange {
				seen = append(seen, p.Status)
			}
		},
	})
	if waited := time.Since(started); waited > 15*time.Second {
		t.Errorf("WaitForJob took %s for a sub-second job", waited.Round(time.Millisecond))
	}
	if err != nil {
		t.Fatalf("WaitForJob: %v", err)
	}
	if job.Status != turbobulk.JobCompleted || job.Data.RowsInserted != 60 {
		t.Errorf("job = %s %s", job.Status, job.Data.Raw)
	}
	if len(seen) == 0 || seen[len(seen)-1] != turbobulk.JobCompleted {
		t.Errorf("status transitions = %v", seen)
	}
	again, err := env.Client.GetJob(ctx(t), submitted.JobID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if again.JobID != job.JobID || again.Status != turbobulk.JobCompleted || again.Name == "" || again.Created == nil {
		t.Errorf("GetJob = %+v", again)
	}
}
