package turbobulk

import (
	"net/url"
	"testing"
	"time"
)

func newTestRequest() *request {
	return &request{form: url.Values{}, body: map[string]any{}, wait: true}
}

func TestLoadOptionsSetFormFields(t *testing.T) {
	cases := []struct {
		name string
		opt  LoadOption
		key  string
		want []string
	}{
		// mode and validation_mode are not here: they are held as typed fields
		// and copied onto the form by Load after validation. See
		// TestEnumOptionsReachTheWire.
		{"conflictConstraint", WithConflictConstraint("uniq_name"), "conflict_constraint", []string{"uniq_name"}},
		{"conflictFields", WithConflictFields("name", "site_id"), "conflict_fields", []string{"name", "site_id"}},
		{"applySaveHooksTrue", WithApplySaveHooks(true), "apply_save_hooks", []string{"true"}},
		{"applySaveHooksFalse", WithApplySaveHooks(false), "apply_save_hooks", []string{"false"}},
		{"createChangelogsFalse", WithCreateChangelogs(false), "create_changelogs", []string{"false"}},
		{"dispatchEventsFalse", WithDispatchEvents(false), "dispatch_events", []string{"false"}},
		{"branch", WithBranch("feature-x"), "branch", []string{"feature-x"}},
		{"dryRun", WithDryRun(), "dry_run", []string{"true"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRequest()
			tc.opt.applyLoad(r)
			got := r.form[tc.key]
			if len(got) != len(tc.want) {
				t.Fatalf("form[%q] = %v, want %v", tc.key, got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("form[%q][%d] = %q, want %q", tc.key, i, got[i], tc.want[i])
				}
			}
		})
	}
}

func TestConflictFieldsAreRepeatedNotJoined(t *testing.T) {
	r := newTestRequest()
	WithConflictFields("name", "site_id", "tenant_id").applyLoad(r)

	got := r.form["conflict_fields"]
	if len(got) != 3 {
		t.Fatalf("len(conflict_fields) = %d, want 3 (must be repeated keys, not joined)", len(got))
	}
	for _, v := range got {
		if v == "name,site_id,tenant_id" {
			t.Fatal("conflict_fields was comma-joined; must be one entry per field")
		}
	}
}

func TestKeyFieldsAreRepeatedNotJoined(t *testing.T) {
	r := newTestRequest()
	WithKeyFields("name", "site_id").applyDelete(r)

	got := r.form["key_fields"]
	if len(got) != 2 {
		t.Fatalf("len(key_fields) = %d, want 2", len(got))
	}
}

func TestDeleteOptionsSetFormFields(t *testing.T) {
	r := newTestRequest()
	WithCascadeNullableFKs(false).applyDelete(r)
	if got := r.form.Get("cascade_nullable_fks"); got != "false" {
		t.Errorf("cascade_nullable_fks = %q, want false", got)
	}
}

func TestPostHooksApplyToLoadAndDelete(t *testing.T) {
	hooks := map[string]bool{"fix_counters": false}

	load := newTestRequest()
	WithPostHooks(hooks).applyLoad(load)
	if load.postHooks == nil {
		t.Error("postHooks not set on a load request")
	}

	del := newTestRequest()
	WithPostHooks(hooks).applyDelete(del)
	if del.postHooks == nil {
		t.Error("postHooks not set on a delete request; the server accepts it on both")
	}
}

func TestExportOptionsSetJSONBody(t *testing.T) {
	r := newTestRequest()
	WithFilters(map[string]any{"site_id": 1}).applyExport(r)
	WithFields("id", "name").applyExport(r)
	WithFormat("parquet").applyExport(r)
	WithIncludeTags(false).applyExport(r)
	WithForceRefresh().applyExport(r)
	WithCheckCacheOnly().applyExport(r)
	WithClientCacheKey("abc123").applyExport(r)
	WithBranch("feature-x").applyExport(r)

	if _, ok := r.body["filters"]; !ok {
		t.Error("body missing filters")
	}
	if f, ok := r.body["fields"].([]string); !ok || len(f) != 2 {
		t.Errorf("body[fields] = %v, want 2 strings", r.body["fields"])
	}
	// format is held as a typed field and copied onto the body by Export after
	// validation, so it is not in body at apply time.
	if r.format != FormatParquet {
		t.Errorf("r.format = %v, want %v", r.format, FormatParquet)
	}
	if r.body["include_tags"] != false {
		t.Errorf("body[include_tags] = %v, want false", r.body["include_tags"])
	}
	if r.body["force_refresh"] != true {
		t.Errorf("body[force_refresh] = %v, want true", r.body["force_refresh"])
	}
	if r.body["check_cache_only"] != true {
		t.Errorf("body[check_cache_only] = %v, want true", r.body["check_cache_only"])
	}
	if r.body["client_cache_key"] != "abc123" {
		t.Errorf("body[client_cache_key] = %v", r.body["client_cache_key"])
	}
	if r.body["branch"] != "feature-x" {
		t.Errorf("body[branch] = %v", r.body["branch"])
	}
}

func TestExportOutputPathIsNotSentToServer(t *testing.T) {
	r := newTestRequest()
	WithOutputPath("/tmp/out.jsonl.gz").applyExport(r)

	if r.outputPath != "/tmp/out.jsonl.gz" {
		t.Errorf("outputPath = %q", r.outputPath)
	}
	if _, ok := r.body["output_path"]; ok {
		t.Error("output_path leaked into the request body; it is client-side only")
	}
}

func TestWithNoWaitClearsWait(t *testing.T) {
	r := newTestRequest()
	if !r.wait {
		t.Fatal("wait should default to true")
	}
	WithNoWait().applyLoad(r)
	if r.wait {
		t.Error("wait = true after WithNoWait, want false")
	}
}

func TestPollOptions(t *testing.T) {
	r := newTestRequest()
	WithPollInterval(250 * time.Millisecond).applyWait(r)
	WithPollTimeout(30 * time.Second).applyWait(r)
	WithPollFailureGrace(5 * time.Second).applyWait(r)
	WithOperationLabel("custom label").applyWait(r)

	if r.pollInterval != 250*time.Millisecond {
		t.Errorf("pollInterval = %v", r.pollInterval)
	}
	if r.pollTimeout != 30*time.Second {
		t.Errorf("pollTimeout = %v", r.pollTimeout)
	}
	if r.pollFailureGrace != 5*time.Second {
		t.Errorf("pollFailureGrace = %v", r.pollFailureGrace)
	}
	if r.operationLabel != "custom label" {
		t.Errorf("operationLabel = %q", r.operationLabel)
	}
}

func TestWithProgressAppliesToRequestAndClient(t *testing.T) {
	called := 0
	fn := func(Progress) { called++ }

	r := newTestRequest()
	WithProgress(fn).applyLoad(r)
	if r.progress == nil {
		t.Fatal("request progress not set")
	}
	r.progress(Progress{})

	var cfg clientConfig
	WithProgress(fn).applyClient(&cfg)
	if cfg.progress == nil {
		t.Fatal("client progress not set")
	}
	cfg.progress(Progress{})

	if called != 2 {
		t.Errorf("progress callback called %d times, want 2", called)
	}
}

func TestTemplateOption(t *testing.T) {
	r := newTestRequest()
	if r.includeOptional {
		t.Fatal("includeOptional should default to false")
	}
	WithOptionalFields().applyTemplate(r)
	if !r.includeOptional {
		t.Error("includeOptional = false after WithOptionalFields")
	}
}

func TestClientOptions(t *testing.T) {
	var cfg clientConfig
	WithBaseURL("http://netbox:8080/").applyClient(&cfg)
	WithToken("nbt_abc.def").applyClient(&cfg)
	WithInsecureSkipVerify().applyClient(&cfg)

	if cfg.baseURL != "http://netbox:8080/" {
		t.Errorf("baseURL = %q (trailing slash is stripped in New, not here)", cfg.baseURL)
	}
	if cfg.token != "nbt_abc.def" {
		t.Errorf("token = %q", cfg.token)
	}
	if !cfg.insecureSkipVerify {
		t.Error("insecureSkipVerify = false")
	}
}
