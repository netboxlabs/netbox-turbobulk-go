//go:build e2e

package e2e

import (
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/parquet"
)

type exportedSite struct {
	ID     int64    `json:"id" parquet:"id"`
	Name   string   `json:"name" parquet:"name"`
	Slug   string   `json:"slug" parquet:"slug"`
	Status string   `json:"status" parquet:"status"`
	Tags   []string `json:"_tags" parquet:"_tags,list,optional"`
}

func readExport(t *testing.T, path string) []exportedSite {
	t.Helper()
	rows, err := turbobulk.ReadJSONL[exportedSite](path)
	if err != nil {
		t.Fatalf("ReadJSONL(%s): %v", path, err)
	}
	return rows
}

func TestExportRoundTripAndCache(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("export")
	sites := env.createSites(t, prefix, 12)
	filters := map[string]any{"name__startswith": prefix}
	out := filepath.Join(t.TempDir(), "nested", "sites.jsonl.gz")

	var events []turbobulk.ProgressEvent
	first, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{
		Model: "dcim.site", Filters: filters, Fields: []string{"id", "name", "slug", "status"}, OutputPath: out,
		Progress: func(p turbobulk.Progress) { events = append(events, p.Event) },
	})
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if first.Cached || first.StatusCode != 202 || first.Job == nil || first.JobID == "" || first.Path != out {
		t.Errorf("first = %+v", first)
	}
	if first.RowCount != 12 || !first.RowCountReported || first.FileSizeBytes <= 0 {
		t.Errorf("counts = rows:%d reported:%v size:%d", first.RowCount, first.RowCountReported, first.FileSizeBytes)
	}
	if first.CacheKey == "" || first.CacheVersion == "" || first.CacheStored == nil || !*first.CacheStored {
		t.Errorf("cache metadata not surfaced from the job: key=%q version=%q stored=%v raw=%s", first.CacheKey, first.CacheVersion, first.CacheStored, first.Job.Data.Raw)
	}
	rows := readExport(t, out)
	if len(rows) != 12 || rows[0].Name == "" || rows[0].ID == 0 {
		t.Fatalf("rows = %d first=%+v", len(rows), rows[0])
	}
	want := map[string]bool{}
	for _, s := range sites {
		want[s.Name] = true
	}
	for _, r := range rows {
		if !want[r.Name] {
			t.Errorf("unexpected row %q", r.Name)
		}
	}
	if _, err := os.Stat(out + ".part"); !errors.Is(err, os.ErrNotExist) {
		t.Error(".part left behind")
	}
	if !containsEvent(events, turbobulk.EventCacheMiss) || !containsEvent(events, turbobulk.EventSaved) {
		t.Errorf("events = %v", events)
	}

	// Same request again. With the filtered-export cache bug (see
	// filteredCacheBug) the server reruns the job; a fixed server serves the
	// cached file. Either way the result must be complete and consistent.
	second, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: filters, Fields: []string{"id", "name", "slug", "status"}})
	if err != nil {
		t.Fatalf("Export(cached): %v", err)
	}
	t.Cleanup(func() { os.Remove(second.Path) })
	if second.CacheKey != first.CacheKey || second.RowCount != 12 || len(readExport(t, second.Path)) != 12 {
		t.Errorf("second = %+v", second)
	}
	if second.Cached {
		if second.StatusCode != 200 || second.Job != nil || second.CacheVersion == "" || second.CacheCreatedAt == nil {
			t.Errorf("cache hit shape = %+v", second)
		}
	} else {
		t.Logf("filtered export was not served from cache: %s", filteredCacheBug)
	}

	// Cache probe after a data change: a miss that names the reason.
	if _, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, []siteRow{{Name: prefix + "-extra", Slug: prefix + "-extra", Status: "active"}}), CreateChangelogs: turbobulk.Bool(false)}); err != nil {
		t.Fatal(err)
	}
	miss, err := env.Client.CheckExportCache(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: filters, Fields: []string{"id", "name", "slug", "status"}})
	if err != nil {
		t.Fatalf("CheckExportCache(miss): %v", err)
	}
	if miss.Cached || !miss.DataChanged || miss.Message == "" {
		t.Errorf("miss = %+v", miss)
	}

	// Force refresh always runs a job and picks up the new row.
	forced, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: filters, ForceRefresh: true})
	if err != nil {
		t.Fatalf("Export(force): %v", err)
	}
	t.Cleanup(func() { os.Remove(forced.Path) })
	if forced.Cached || forced.Job == nil || forced.RowCount != 13 {
		t.Errorf("forced = %+v", forced)
	}
}

// filteredCacheBug describes a TurboBulk server defect observed during
// development (tracked as TRB-47): cache validation compares the model's total row count with the
// cache entry's (filtered) row count to detect deletes, so a filtered export
// whose row count differs from the table size is never served from cache.
const filteredCacheBug = "TurboBulk server bug TRB-47: filtered export caches are invalidated by the global row-count check (has_model_changed cached_row_count)"

// TestExportCacheHitConditionalAndProbe exercises the cache-hit paths with an
// unfiltered export, which the row-count check cannot spoil. extras.tag is
// small on any NetBox and nothing in this suite modifies tags after setup.
func TestExportCacheHitConditionalAndProbe(t *testing.T) {
	env := newEnv(t)
	req := turbobulk.ExportRequest{Model: "extras.tag", Fields: []string{"id", "name", "slug"}}

	warm, err := env.Client.Export(ctx(t), withForce(req, true))
	if err != nil {
		t.Fatalf("Export(warm): %v", err)
	}
	t.Cleanup(func() { removeFile(warm.Path) })
	if warm.Cached || warm.CacheKey == "" || warm.CacheVersion == "" || warm.RowCount < 1 {
		t.Fatalf("warm = %+v", warm)
	}

	hit, err := env.Client.Export(ctx(t), req)
	if err != nil {
		t.Fatalf("Export(hit): %v", err)
	}
	t.Cleanup(func() { removeFile(hit.Path) })
	if !hit.Cached || hit.StatusCode != 200 || hit.Job != nil || hit.CacheKey != warm.CacheKey || hit.CacheVersion != warm.CacheVersion || hit.CacheCreatedAt == nil {
		t.Fatalf("hit = %+v", hit)
	}
	if hit.RowCount != warm.RowCount || hit.FileSizeBytes != warm.FileSizeBytes {
		t.Errorf("hit counts = %d/%d, warm = %d/%d", hit.RowCount, hit.FileSizeBytes, warm.RowCount, warm.FileSizeBytes)
	}
	rows, err := turbobulk.ReadJSONL[map[string]any](hit.Path)
	if err != nil || int64(len(rows)) != hit.RowCount {
		t.Errorf("cached file rows = %d err=%v", len(rows), err)
	}

	// Conditional request with the current key+version: 304, nothing downloaded.
	cond := req
	cond.ClientCacheKey, cond.ClientCacheVersion = hit.CacheKey, hit.CacheVersion
	notModified, err := env.Client.Export(ctx(t), cond)
	if err != nil {
		t.Fatalf("Export(conditional): %v", err)
	}
	if !notModified.NotModified || notModified.StatusCode != 304 || notModified.Path != "" || notModified.CacheKey != hit.CacheKey || notModified.CacheVersion != hit.CacheVersion {
		t.Errorf("conditional = %+v", notModified)
	}
	// A stale version or a wrong key must not get a 304.
	for name, mutate := range map[string]func(*turbobulk.ExportRequest){
		"stale version": func(r *turbobulk.ExportRequest) { r.ClientCacheVersion = "0" },
		"wrong key":     func(r *turbobulk.ExportRequest) { r.ClientCacheKey = "deadbeef" },
	} {
		r := cond
		r.NoDownload = true
		mutate(&r)
		res, err := env.Client.Export(ctx(t), r)
		if err != nil {
			t.Fatalf("Export(%s): %v", name, err)
		}
		if res.NotModified || !res.Cached || res.CacheVersion != hit.CacheVersion {
			t.Errorf("%s = %+v", name, res)
		}
	}

	probe, err := env.Client.CheckExportCache(ctx(t), req)
	if err != nil {
		t.Fatalf("CheckExportCache: %v", err)
	}
	if !probe.Cached || probe.Path != "" || probe.CacheKey != hit.CacheKey || probe.DownloadURL == "" {
		t.Errorf("probe = %+v", probe)
	}
	// The cached file is downloadable on its own through the cache endpoint.
	path, err := env.Client.Download(ctx(t), probe.DownloadURL, "")
	if err != nil {
		t.Fatalf("Download(cache): %v", err)
	}
	t.Cleanup(func() { removeFile(path) })
	if n, _ := turbobulk.ReadJSONL[map[string]any](path); int64(len(n)) != hit.RowCount {
		t.Errorf("cache download rows = %d", len(n))
	}
}

func withForce(req turbobulk.ExportRequest, force bool) turbobulk.ExportRequest {
	req.ForceRefresh = force
	return req
}

func containsEvent(events []turbobulk.ProgressEvent, want turbobulk.ProgressEvent) bool {
	for _, e := range events {
		if e == want {
			return true
		}
	}
	return false
}

func TestExportTagsCustomFieldsAndParquet(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("export-fmt")
	env.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})
	rows := []siteRow{
		{Name: prefix + "-1", Slug: prefix + "-1", Status: "active", Tags: []string{env.Fixtures.TagSlug}, CustomFieldData: map[string]any{env.Fixtures.CustomField: "x"}},
		{Name: prefix + "-2", Slug: prefix + "-2", Status: "planned"},
	}
	if _, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, rows), CreateChangelogs: turbobulk.Bool(false)}); err != nil {
		t.Fatal(err)
	}
	filters := map[string]any{"name__startswith": prefix}

	withTags, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: filters, IncludeTags: turbobulk.Bool(true), IncludeCustomFields: turbobulk.Bool(true), ForceRefresh: true})
	if err != nil {
		t.Fatalf("Export(tags): %v", err)
	}
	t.Cleanup(func() { os.Remove(withTags.Path) })
	full, err := turbobulk.ReadJSONL[map[string]any](withTags.Path)
	if err != nil {
		t.Fatal(err)
	}
	if len(full) != 2 {
		t.Fatalf("rows = %d", len(full))
	}
	var tagged map[string]any
	for _, r := range full {
		if r["name"] == prefix+"-1" {
			tagged = r
		}
	}
	tags, _ := tagged["_tags"].([]any)
	if len(tags) != 1 || tags[0] != env.Fixtures.TagSlug {
		t.Errorf("_tags = %v (row keys %v)", tagged["_tags"], keys(tagged))
	}
	// custom_field_data is exported as a JSON document encoded in a string (the
	// same representation Parquet exports use), so it needs a second decode.
	cfRaw, _ := tagged["custom_field_data"].(string)
	var cf map[string]any
	if err := json.Unmarshal([]byte(cfRaw), &cf); err != nil || cf[env.Fixtures.CustomField] != "x" {
		t.Errorf("custom_field_data = %#v (%v)", tagged["custom_field_data"], err)
	}
	// Foreign keys are exported as <field>_id columns.
	if _, ok := tagged["region_id"]; !ok {
		t.Errorf("region_id column missing: %v", keys(tagged))
	}

	without, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: filters, Fields: []string{"id", "name"}, IncludeTags: turbobulk.Bool(false), IncludeCustomFields: turbobulk.Bool(false), ForceRefresh: true})
	if err != nil {
		t.Fatalf("Export(no tags): %v", err)
	}
	t.Cleanup(func() { os.Remove(without.Path) })
	slim, _ := turbobulk.ReadJSONL[map[string]any](without.Path)
	if len(slim) != 2 || len(slim[0]) != 2 {
		t.Errorf("field selection produced %v", slim)
	}

	pqPath := filepath.Join(t.TempDir(), "sites.parquet")
	pqResult, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: filters, Fields: []string{"id", "name", "slug", "status"}, Format: turbobulk.FormatParquet, IncludeTags: turbobulk.Bool(true), OutputPath: pqPath, ForceRefresh: true})
	if err != nil {
		t.Fatalf("Export(parquet): %v", err)
	}
	if pqResult.RowCount != 2 || pqResult.Path != pqPath {
		t.Errorf("parquet result = %+v", pqResult)
	}
	pqRows, err := parquet.ReadFile[exportedSite](pqPath)
	if err != nil {
		t.Fatalf("parquet.ReadFile: %v", err)
	}
	if len(pqRows) != 2 || pqRows[0].Name == "" {
		t.Errorf("parquet rows = %+v", pqRows)
	}
	// Format inference when no OutputPath is given.
	inferred, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: filters, Fields: []string{"id"}, Format: turbobulk.FormatParquet})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(inferred.Path) })
	if !strings.HasSuffix(inferred.Path, ".parquet") {
		t.Errorf("inferred path = %s", inferred.Path)
	}
}

func keys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestExportManualFlow(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("export-manual")
	env.createSites(t, prefix, 3)
	filters := map[string]any{"name__startswith": prefix}

	submitted, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: filters, NoWait: true, ForceRefresh: true})
	if err != nil {
		t.Fatalf("Export(NoWait): %v", err)
	}
	if submitted.JobID == "" || submitted.Job != nil || submitted.Path != "" || submitted.Status.IsTerminal() {
		t.Fatalf("submitted = %+v", submitted)
	}
	job, err := env.Client.WaitForJob(ctx(t), submitted.JobID, turbobulk.WaitOptions{PollInterval: 200 * time.Millisecond, Backoff: &turbobulk.PollBackoff{Initial: 100 * time.Millisecond, Max: time.Second, Factor: 1.5}})
	if err != nil {
		t.Fatalf("WaitForJob: %v", err)
	}
	if job.Status != turbobulk.JobCompleted || job.Data.RowsExported != 3 || job.DownloadURL == "" {
		t.Errorf("job = %+v data=%s", job, job.Data.Raw)
	}
	out := filepath.Join(t.TempDir(), "manual.jsonl.gz")
	path, err := env.Client.DownloadJob(ctx(t), job, out)
	if err != nil {
		t.Fatalf("DownloadJob: %v", err)
	}
	if path != out || len(readExport(t, path)) != 3 {
		t.Errorf("downloaded %s", path)
	}

	// NoDownload returns the URL for a later Download call.
	deferred, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: filters, NoDownload: true})
	if err != nil {
		t.Fatalf("Export(NoDownload): %v", err)
	}
	if deferred.Path != "" || deferred.DownloadURL == "" {
		t.Fatalf("deferred = %+v", deferred)
	}
	path, err = env.Client.Download(ctx(t), deferred.DownloadURL, "")
	if err != nil {
		t.Fatalf("Download: %v", err)
	}
	t.Cleanup(func() { os.Remove(path) })
	if !strings.HasSuffix(path, ".jsonl.gz") || len(readExport(t, path)) != 3 {
		t.Errorf("Download produced %s", path)
	}
	// Streaming through Django (stream=true) also works for local storage.
	streamed, err := env.Client.Download(ctx(t), deferred.DownloadURL+"?stream=true", filepath.Join(t.TempDir(), "s.jsonl.gz"))
	if err != nil {
		t.Fatalf("Download(stream): %v", err)
	}
	if len(readExport(t, streamed)) != 3 {
		t.Error("streamed download content")
	}
}

func TestExportEdgeCases(t *testing.T) {
	env := newEnv(t)
	// Empty result set.
	empty, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: map[string]any{"name__startswith": env.name("nothing-matches")}, ForceRefresh: true})
	if err != nil {
		t.Fatalf("Export(empty): %v", err)
	}
	t.Cleanup(func() { os.Remove(empty.Path) })
	if empty.RowCount != 0 || empty.Path == "" {
		t.Errorf("empty = %+v", empty)
	}
	if rows := readExport(t, empty.Path); len(rows) != 0 {
		t.Errorf("empty export has %d rows", len(rows))
	}
	// Export-only models can be exported...
	pm, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.portmapping", Filters: map[string]any{"id__lt": 0}, NoDownload: true, ForceRefresh: true})
	if err != nil {
		t.Fatalf("Export(portmapping): %v", err)
	}
	if pm.RowCount != 0 {
		t.Errorf("portmapping = %+v", pm)
	}
	var apiErr *turbobulk.APIError
	// ...an unknown filter field is only discovered when the job builds the
	// queryset, so it surfaces as a failed job naming the bad keyword.
	_, err = env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: map[string]any{"no_such_field__gt": 1}})
	var jobErr *turbobulk.JobFailedError
	switch {
	case errors.As(err, &apiErr) && apiErr.ErrorType == turbobulk.ErrorTypeInvalidFilter:
	case errors.As(err, &jobErr) && strings.Contains(err.Error(), "no_such_field"):
	default:
		t.Errorf("invalid filter: %T %v", err, err)
	}
	_, err = env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.nosuch"})
	if !errors.As(err, &apiErr) || apiErr.ErrorType != turbobulk.ErrorTypeModelNotFound {
		t.Errorf("unknown model: %v", err)
	}
	// Sensitive columns are filtered out of export: users.token never exposes keys.
	_, err = env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "users.token", Filters: map[string]any{"key": "x"}})
	if err == nil {
		t.Error("filtering tokens by key was accepted")
	}
}
