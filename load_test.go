package turbobulk

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go/internal/testutil"
)

// parseMultipart decodes a recorded multipart body into repeated form values
// and the uploaded file's name and contents.
func parseMultipart(t *testing.T, rec testutil.Recorded) (map[string][]string, string, []byte) {
	t.Helper()
	_, params, err := mime.ParseMediaType(rec.Header.Get("Content-Type"))
	if err != nil {
		t.Fatalf("parse Content-Type: %v", err)
	}
	mr := multipart.NewReader(strings.NewReader(string(rec.Body)), params["boundary"])
	form, err := mr.ReadForm(1 << 20)
	if err != nil {
		t.Fatalf("read multipart form: %v", err)
	}
	fields := map[string][]string{}
	for k, v := range form.Value {
		fields[k] = v
	}
	var name string
	var content []byte
	if fhs := form.File["file"]; len(fhs) > 0 {
		name = fhs[0].Filename
		f, err := fhs[0].Open()
		if err != nil {
			t.Fatalf("open uploaded file: %v", err)
		}
		defer func() { _ = f.Close() }()
		// A single Read is not guaranteed to fill the buffer (io.Reader's
		// contract permits short reads), so use io.ReadAll rather than one
		// f.Read(buf) call to avoid flaky truncated reads.
		content, err = io.ReadAll(f)
		if err != nil {
			t.Fatalf("read uploaded file: %v", err)
		}
	}
	return fields, name, content
}

func writeTempData(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp data: %v", err)
	}
	return p
}

// jobServer answers the submit endpoint with a job id and the status endpoint
// with a completed job.
func jobServer(t *testing.T) (*testutil.Server, *Client) {
	t.Helper()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/jobs/") {
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"completed","data":{"rows_affected":3}}`))
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
	})
	return srv, mustClient(t, srv.URL, "nbt_k.v")
}

func TestLoadSendsDefaultFormFields(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "sites.jsonl", `{"name":"s1"}`+"\n")

	if _, err := c.Load(context.Background(), "dcim.site", path, WithPollInterval(time.Millisecond)); err != nil {
		t.Fatalf("Load: %v", err)
	}

	fields, filename, content := parseMultipart(t, srv.Requests()[0])
	want := map[string]string{
		"model":             "dcim.site",
		"mode":              "insert",
		"validation_mode":   "auto",
		"create_changelogs": "true",
	}
	for k, v := range want {
		if got := fields[k]; len(got) != 1 || got[0] != v {
			t.Errorf("form[%q] = %v, want [%q]", k, got, v)
		}
	}
	if _, ok := fields["dry_run"]; ok {
		t.Error("dry_run present when not requested")
	}
	if _, ok := fields["apply_save_hooks"]; ok {
		t.Error("apply_save_hooks present when not requested")
	}
	if filename != "sites.jsonl" {
		t.Errorf("uploaded filename = %q, want sites.jsonl", filename)
	}
	if string(content) != `{"name":"s1"}`+"\n" {
		t.Errorf("uploaded content = %q", content)
	}
}

func TestLoadPostsToLoadEndpoint(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	if _, err := c.Load(context.Background(), "dcim.site", path, WithPollInterval(time.Millisecond)); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if p := srv.Requests()[0].Path; p != "/api/plugins/turbobulk/load/" {
		t.Errorf("path = %q", p)
	}
}

func TestLoadConflictFieldsAreRepeatedOnTheWire(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	_, err := c.Load(context.Background(), "dcim.device", path,
		WithMode(ModeUpsert),
		WithConflictFields("name", "site_id"),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	got := fields["conflict_fields"]
	if len(got) != 2 || got[0] != "name" || got[1] != "site_id" {
		t.Fatalf("conflict_fields = %v, want [name site_id] as separate entries", got)
	}
	for _, v := range got {
		if strings.Contains(v, ",") {
			t.Errorf("conflict_fields entry %q is comma-joined", v)
		}
	}
}

func TestLoadConflictConstraint(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	_, err := c.Load(context.Background(), "dcim.device", path,
		WithMode(ModeUpsert),
		WithConflictConstraint("dcim_device_unique_name_site"),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	if got := fields["conflict_constraint"]; len(got) != 1 || got[0] != "dcim_device_unique_name_site" {
		t.Errorf("conflict_constraint = %v", got)
	}
}

func TestLoadApplySaveHooks(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		opts []LoadOption
		want string // "" means the field must be absent
	}{
		{"true", []LoadOption{WithApplySaveHooks(true)}, "true"},
		{"false", []LoadOption{WithApplySaveHooks(false)}, "false"},
		{"omitted", nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, c := jobServer(t)
			path := writeTempData(t, "d.jsonl", "{}\n")

			opts := append(tc.opts, WithPollInterval(time.Millisecond))
			if _, err := c.Load(context.Background(), "dcim.device", path, opts...); err != nil {
				t.Fatalf("Load: %v", err)
			}
			fields, _, _ := parseMultipart(t, srv.Requests()[0])
			got, present := fields["apply_save_hooks"]
			if tc.want == "" {
				if present {
					t.Errorf("apply_save_hooks = %v, want absent", got)
				}
				return
			}
			if !present || got[0] != tc.want {
				t.Errorf("apply_save_hooks = %v, want [%q]", got, tc.want)
			}
		})
	}
}

// TestDispatchEventsTriState covers the third state that has no bool to carry
// it: omitting the option must leave "dispatch_events" off the form entirely so
// the server's global setting stands. Both call types are exercised because
// WithDispatchEvents is a LoadOption and a DeleteOption.
func TestDispatchEventsTriState(t *testing.T) {
	t.Parallel()
	calls := []struct {
		name string
		do   func(*Client, string, ...WriteOption) error
	}{
		{"Load", func(c *Client, path string, opts ...WriteOption) error {
			lo := []LoadOption{WithPollInterval(time.Millisecond)}
			for _, o := range opts {
				lo = append(lo, o)
			}
			_, err := c.Load(context.Background(), "dcim.device", path, lo...)
			return err
		}},
		{"Delete", func(c *Client, path string, opts ...WriteOption) error {
			do := []DeleteOption{WithPollInterval(time.Millisecond)}
			for _, o := range opts {
				do = append(do, o)
			}
			_, err := c.Delete(context.Background(), "dcim.device", path, do...)
			return err
		}},
	}
	states := []struct {
		name string
		opts []WriteOption
		want string // "" means the field must be absent
	}{
		{"true", []WriteOption{WithDispatchEvents(true)}, "true"},
		{"false", []WriteOption{WithDispatchEvents(false)}, "false"},
		{"omitted", nil, ""},
	}

	for _, call := range calls {
		for _, st := range states {
			t.Run(call.name+"/"+st.name, func(t *testing.T) {
				srv, c := jobServer(t)
				path := writeTempData(t, "d.jsonl", "{}\n")

				if err := call.do(c, path, st.opts...); err != nil {
					t.Fatalf("%s: %v", call.name, err)
				}
				fields, _, _ := parseMultipart(t, srv.Requests()[0])
				got, present := fields["dispatch_events"]
				if st.want == "" {
					if present {
						t.Errorf("dispatch_events = %v, want absent so the server default applies", got)
					}
					return
				}
				if !present || got[0] != st.want {
					t.Errorf("dispatch_events = %v, want [%q]", got, st.want)
				}
			})
		}
	}
}

func TestLoadPostHooksAreJSONEncoded(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	_, err := c.Load(context.Background(), "dcim.device", path,
		WithPostHooks(map[string]bool{"fix_counters": false}),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	got := fields["post_hooks"]
	if len(got) != 1 || !strings.Contains(got[0], `"fix_counters":false`) {
		t.Errorf("post_hooks = %v, want JSON-encoded", got)
	}
}

func TestDeletePostHooksAreJSONEncoded(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "ids.jsonl", `{"id":1}`+"\n")

	_, err := c.Delete(context.Background(), "dcim.device", path,
		WithPostHooks(map[string]bool{"fix_counters": false}),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}
	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	got := fields["post_hooks"]
	if len(got) != 1 || !strings.Contains(got[0], `"fix_counters":false`) {
		t.Errorf("post_hooks = %v, want JSON-encoded on delete too", got)
	}
}

func TestLoadDryRunSetsFieldAndLabel(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	var labels []string
	_, err := c.Load(context.Background(), "dcim.site", path,
		WithDryRun(),
		WithPollInterval(time.Millisecond),
		WithProgress(func(p Progress) { labels = append(labels, p.Operation) }),
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	if got := fields["dry_run"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("dry_run = %v, want [true]", got)
	}
	if len(labels) == 0 || !strings.Contains(labels[0], "dry-run") {
		t.Errorf("operation label = %v, want it to contain \"dry-run\"", labels)
	}
}

func TestValidateForcesDryRun(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	_, err := c.Validate(context.Background(), "dcim.device", path,
		WithMode(ModeUpsert),
		WithConflictFields("name", "site"),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}

	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	if got := fields["dry_run"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("dry_run = %v, want [true]", got)
	}
	if got := fields["mode"]; len(got) != 1 || got[0] != "upsert" {
		t.Errorf("mode = %v, want [upsert] — options must reach the request", got)
	}
	if got := fields["conflict_fields"]; len(got) != 2 {
		t.Errorf("conflict_fields = %v, want 2 entries", got)
	}
}

func TestDeleteSendsDefaultsAndKeyFields(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "ids.jsonl", `{"id":1}`+"\n")

	_, err := c.Delete(context.Background(), "dcim.device", path,
		WithKeyFields("name", "site_id"),
		WithPollInterval(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if p := srv.Requests()[0].Path; p != "/api/plugins/turbobulk/delete/" {
		t.Errorf("path = %q", p)
	}
	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	if got := fields["cascade_nullable_fks"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("cascade_nullable_fks = %v, want [true]", got)
	}
	if got := fields["create_changelogs"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("create_changelogs = %v, want [true]", got)
	}
	if got := fields["key_fields"]; len(got) != 2 {
		t.Fatalf("key_fields = %v, want 2 separate entries", got)
	}
	if _, ok := fields["dry_run"]; ok {
		t.Error("dry_run present when not requested")
	}
}

func TestDeleteDryRun(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "ids.jsonl", `{"id":1}`+"\n")

	if _, err := c.Delete(context.Background(), "dcim.site", path, WithDryRun(), WithPollInterval(time.Millisecond)); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	fields, _, _ := parseMultipart(t, srv.Requests()[0])
	if got := fields["dry_run"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("dry_run = %v, want [true]", got)
	}
}

func TestLoadWithNoWaitSkipsPolling(t *testing.T) {
	t.Parallel()
	srv, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	got, err := c.Load(context.Background(), "dcim.site", path, WithNoWait())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.Status != "pending" {
		t.Errorf("Status = %q, want the unpolled submit response", got.Status)
	}
	if n := len(srv.Requests()); n != 1 {
		t.Errorf("made %d requests, want 1 (no polling)", n)
	}
}

func TestLoadMissingFileFails(t *testing.T) {
	t.Parallel()
	_, c := jobServer(t)

	_, err := c.Load(context.Background(), "dcim.site", "/nonexistent/path.jsonl")
	if err == nil {
		t.Fatal("Load succeeded with a missing file")
	}
	if !errors.Is(err, ErrTurboBulk) {
		t.Errorf("error does not unwrap to ErrTurboBulk: %v", err)
	}
	// Checked by type rather than by matching the message for "not found":
	// the cause from os.Open is reachable, so there is no need to depend on
	// wording. See TestLoadMissingFileIsDistinguishable in errors_test.go.
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("errors.Is(err, fs.ErrNotExist) = false, want true: %v", err)
	}
	if !strings.Contains(err.Error(), "/nonexistent/path.jsonl") {
		t.Errorf("error = %q, want it to name the file", err)
	}
}

// A submit response with no job_id means nothing was queued to wait for, so
// the waiting path must fail rather than return the zero-valued submit
// response as a success. The empty body case reaches the same path because
// decodeJSON treats an empty body as a no-op.
func TestSubmitWithoutJobIDFailsWhenWaiting(t *testing.T) {
	bodies := map[string]string{
		"no job_id":  `{"status":"pending"}`,
		"empty body": "",
	}
	calls := map[string]func(c *Client, path string) (*JobResult, error){
		"Load": func(c *Client, path string) (*JobResult, error) {
			return c.Load(context.Background(), "dcim.site", path, WithPollInterval(time.Millisecond))
		},
		"Delete": func(c *Client, path string) (*JobResult, error) {
			return c.Delete(context.Background(), "dcim.site", path, WithPollInterval(time.Millisecond))
		},
	}
	for bodyName, body := range bodies {
		for callName, call := range calls {
			t.Run(callName+"/"+bodyName, func(t *testing.T) {
				srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusAccepted)
					_, _ = w.Write([]byte(body))
				})
				c := mustClient(t, srv.URL, "nbt_k.v")
				path := writeTempData(t, "d.jsonl", "{}\n")

				got, err := call(c, path)
				if err == nil {
					t.Fatalf("%s succeeded with result %+v, want an error", callName, got)
				}
				var ve *ValidationError
				if !errors.As(err, &ve) {
					t.Errorf("error = %T %v, want *ValidationError", err, err)
				}
				if !strings.Contains(err.Error(), "job_id") {
					t.Errorf("error = %q, want it to mention job_id", err)
				}
				if n := len(srv.Requests()); n != 1 {
					t.Errorf("made %d requests, want 1 (no polling without a job ID)", n)
				}
			})
		}
	}
}

func TestLoadWithNoWaitReturnsSubmitResponseWithoutJobID(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"pending"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")
	path := writeTempData(t, "d.jsonl", "{}\n")

	got, err := c.Load(context.Background(), "dcim.site", path, WithNoWait())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.Status != "pending" {
		t.Errorf("Status = %q, want the unpolled submit response", got.Status)
	}
}
