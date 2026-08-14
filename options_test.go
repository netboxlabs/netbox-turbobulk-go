package turbobulk

import (
	"encoding/json"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
)

func newTestRequest() *request {
	return &request{form: url.Values{}, wait: true}
}

// The named option unions must stay in sync with the adapters that implement
// them: a missing apply* method would otherwise only surface at the call site
// that needed it. Asserted at compile time, which is where it belongs.
var (
	_ WriteOption    = writeOpt(nil)
	_ JobOption      = jobOpt(nil)
	_ PollOption     = pollOpt(nil)
	_ ProgressOption = progressOption{}

	// Each union must also satisfy every single-call interface it is built
	// from, since that is what lets one value be passed to any of those calls.
	_ LoadOption   = writeOpt(nil)
	_ DeleteOption = writeOpt(nil)
	_ ExportOption = jobOpt(nil)
	_ WaitOption   = pollOpt(nil)
	_ ClientOption = progressOption{}
)

// The ten constructors that used to return an anonymous interface literal must
// keep satisfying it, because a caller may have written that literal out — in a
// variable, a slice, or a wrapper's signature. A named interface and an
// anonymous one with the same method set have identical underlying types, so
// this holds; the assertions below are what would catch it if a union's member
// set were ever narrowed.
var (
	_ interface {
		LoadOption
		DeleteOption
	} = WithDryRun()

	_ interface {
		LoadOption
		DeleteOption
	} = WithPostHooks(nil)

	_ interface {
		LoadOption
		DeleteOption
	} = WithCreateChangelogs(true)

	_ interface {
		LoadOption
		DeleteOption
	} = WithDispatchEvents(true)

	_ interface {
		LoadOption
		DeleteOption
		ExportOption
	} = WithBranch("b")

	_ interface {
		LoadOption
		DeleteOption
		ExportOption
	} = WithNoWait()

	_ interface {
		LoadOption
		DeleteOption
		ExportOption
		WaitOption
	} = WithPollInterval(time.Second)

	_ interface {
		LoadOption
		DeleteOption
		ExportOption
		WaitOption
	} = WithPollTimeout(time.Second)

	_ interface {
		LoadOption
		DeleteOption
		ExportOption
		WaitOption
	} = WithPollFailureGrace(time.Second)

	_ interface {
		ClientOption
		LoadOption
		DeleteOption
		ExportOption
		WaitOption
	} = WithProgress(nil)
)

// TestNamedUnionsAreUsableAsTheirMembers exercises at run time what the
// assertions above check at compile time: one value reaching each of the calls
// its union covers. A compile-time assertion proves the method set exists; this
// proves the option actually applies through it.
func TestNamedUnionsAreUsableAsTheirMembers(t *testing.T) {
	t.Parallel()
	t.Run("WriteOption reaches Load and Delete", func(t *testing.T) {
		opt := WithDryRun()

		load := newTestRequest()
		opt.applyLoad(load)
		del := newTestRequest()
		opt.applyDelete(del)

		for name, r := range map[string]*request{"load": load, "delete": del} {
			if !r.dryRun {
				t.Errorf("%s: dryRun = false, want true", name)
			}
		}
	})

	t.Run("JobOption reaches Load, Delete and Export", func(t *testing.T) {
		opt := WithBranch("feature-x")

		load, del, exp := newTestRequest(), newTestRequest(), newTestRequest()
		opt.applyLoad(load)
		opt.applyDelete(del)
		opt.applyExport(exp)

		if got := load.form.Get("branch"); got != "feature-x" {
			t.Errorf("load: branch = %q", got)
		}
		if got := del.form.Get("branch"); got != "feature-x" {
			t.Errorf("delete: branch = %q", got)
		}
		if got := exp.exportBody.Branch; got != "feature-x" {
			t.Errorf("export: exportBody.Branch = %q", got)
		}
	})

	t.Run("PollOption reaches all four", func(t *testing.T) {
		opt := WithPollInterval(3 * time.Second)

		reqs := map[string]*request{
			"load": newTestRequest(), "delete": newTestRequest(),
			"export": newTestRequest(), "wait": newTestRequest(),
		}
		opt.applyLoad(reqs["load"])
		opt.applyDelete(reqs["delete"])
		opt.applyExport(reqs["export"])
		opt.applyWait(reqs["wait"])

		for name, r := range reqs {
			if r.pollInterval != 3*time.Second {
				t.Errorf("%s: pollInterval = %s, want 3s", name, r.pollInterval)
			}
		}
	})

	t.Run("ProgressOption reaches New and the four calls", func(t *testing.T) {
		var calls int
		opt := WithProgress(func(Progress) { calls++ })

		var cfg clientConfig
		opt.applyClient(&cfg)
		if cfg.progress == nil {
			t.Error("progress not set on clientConfig")
		}

		reqs := map[string]*request{
			"load": newTestRequest(), "delete": newTestRequest(),
			"export": newTestRequest(), "wait": newTestRequest(),
		}
		opt.applyLoad(reqs["load"])
		opt.applyDelete(reqs["delete"])
		opt.applyExport(reqs["export"])
		opt.applyWait(reqs["wait"])

		for name, r := range reqs {
			if r.progress == nil {
				t.Errorf("%s: progress not set", name)
			}
		}
	})
}

func TestLoadOptionsSetFormFields(t *testing.T) {
	t.Parallel()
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
		// dry_run is not here for the same reason as mode: it is a typed field
		// encoded by Load and Delete after validation. Its presence and absence
		// on the wire are covered in load_test.go.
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
	t.Parallel()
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
	t.Parallel()
	r := newTestRequest()
	WithKeyFields("name", "site_id").applyDelete(r)

	got := r.form["key_fields"]
	if len(got) != 2 {
		t.Fatalf("len(key_fields) = %d, want 2", len(got))
	}
}

func TestDeleteOptionsSetFormFields(t *testing.T) {
	t.Parallel()
	r := newTestRequest()
	WithCascadeNullableFKs(false).applyDelete(r)
	if got := r.form.Get("cascade_nullable_fks"); got != "false" {
		t.Errorf("cascade_nullable_fks = %q, want false", got)
	}
}

func TestPostHooksApplyToLoadAndDelete(t *testing.T) {
	t.Parallel()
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

func TestExportOptionsFillTheBody(t *testing.T) {
	t.Parallel()
	r := newTestRequest()
	WithFilters(map[string]any{"site_id": 1}).applyExport(r)
	WithFields("id", "name").applyExport(r)
	WithFormat("parquet").applyExport(r)
	WithIncludeTags(false).applyExport(r)
	WithForceRefresh().applyExport(r)
	WithCheckCacheOnly().applyExport(r)
	WithClientCacheKey("abc123").applyExport(r)
	WithBranch("feature-x").applyExport(r)

	// Compared as one value rather than field by field: the struct makes the
	// whole expected payload writable in one place, and a field added to
	// exportBody without a corresponding option shows up here as a diff.
	want := exportBody{
		Filters:        map[string]any{"site_id": 1},
		Fields:         []string{"id", "name"},
		Format:         FormatParquet,
		IncludeTags:    false,
		ForceRefresh:   true,
		CheckCacheOnly: true,
		ClientCacheKey: "abc123",
		Branch:         "feature-x",
	}
	if !reflect.DeepEqual(r.exportBody, want) {
		t.Errorf("exportBody =\n\t%+v\nwant\n\t%+v", r.exportBody, want)
	}
}

func TestExportOutputPathIsNotSentToServer(t *testing.T) {
	t.Parallel()
	r := newTestRequest()
	WithOutputPath("/tmp/out.jsonl.gz").applyExport(r)

	if r.outputPath != "/tmp/out.jsonl.gz" {
		t.Errorf("outputPath = %q", r.outputPath)
	}
	// exportBody has no output_path field at all, so this is now structural
	// rather than a matter of nobody having set the key. Asserted on the
	// marshaled form, which is what actually goes over the wire.
	encoded, err := json.Marshal(r.exportBody)
	if err != nil {
		t.Fatalf("marshal exportBody: %v", err)
	}
	if strings.Contains(string(encoded), "output_path") {
		t.Errorf("output_path leaked into the request body %s; it is client-side only", encoded)
	}
}

func TestWithNoWaitClearsWait(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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
