package turbobulk

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// capturedUpload is what a submission handler saw.
type capturedUpload struct {
	path     string
	fields   map[string][]string
	filename string
	fileBody []byte
	length   int64
	auth     string
}

// submissionServer accepts a multipart load/delete, records it, and then
// serves a job that completes on the first poll with the given data.
func submissionServer(t *testing.T, jobData string) (http.Handler, *capturedUpload, *atomic.Int32) {
	t.Helper()
	captured := &capturedUpload{}
	var polls atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && (r.URL.Path == "/api/plugins/turbobulk/load/" || r.URL.Path == "/api/plugins/turbobulk/delete/"):
			captured.path = r.URL.Path
			captured.length = r.ContentLength
			captured.auth = r.Header.Get("Authorization")
			mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || mediaType != "multipart/form-data" {
				t.Errorf("content type %q: %v", r.Header.Get("Content-Type"), err)
				w.WriteHeader(400)
				return
			}
			reader := multipart.NewReader(r.Body, params["boundary"])
			captured.fields = map[string][]string{}
			for {
				part, err := reader.NextPart()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Errorf("multipart: %v", err)
					w.WriteHeader(400)
					return
				}
				data, _ := io.ReadAll(part)
				if part.FormName() == "file" {
					captured.filename = part.FileName()
					captured.fileBody = data
					if ct := part.Header.Get("Content-Type"); ct != "application/octet-stream" {
						t.Errorf("file part content type = %q", ct)
					}
					continue
				}
				captured.fields[part.FormName()] = append(captured.fields[part.FormName()], string(data))
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			w.Write([]byte(`{"job_id":"job-1","status":"pending","status_url":"http://x/api/plugins/turbobulk/jobs/job-1/","message":"submitted","dry_run":` + strconv.FormatBool(captured.fields["dry_run"] != nil) + `}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/plugins/turbobulk/jobs/job-1/":
			polls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"job_id":"job-1","name":"Bulk Load","status":"completed","duration_seconds":0.5,"data":` + jobData + `}`))
		default:
			http.NotFound(w, r)
		}
	})
	return handler, captured, &polls
}

func writeTempJSONL(t *testing.T, name string, rows ...string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	var buf bytes.Buffer
	for _, row := range rows {
		buf.WriteString(row + "\n")
	}
	data := buf.Bytes()
	if strings.HasSuffix(name, ".gz") {
		var gz bytes.Buffer
		w := gzip.NewWriter(&gz)
		w.Write(data)
		w.Close()
		data = gz.Bytes()
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadSendsEveryFieldAndStreamsTheFile(t *testing.T) {
	handler, captured, polls := submissionServer(t, `{"model":"dcim.device","mode":"upsert","rows_affected":2,"rows_inserted":1,"rows_updated":1}`)
	client, _ := newTestClient(t, handler)
	path := writeTempJSONL(t, "devices.jsonl.gz", `{"name":"a"}`, `{"name":"b"}`)

	var events []ProgressEvent
	job, err := client.Load(context.Background(), LoadRequest{
		Model:              "dcim.device",
		DataPath:           path,
		Mode:               ModeUpsert,
		ConflictFields:     []string{"name", "site_id"},
		ConflictConstraint: "dcim_device_unique_name_site_tenant",
		ValidationMode:     ValidationFull,
		PostHooks:          map[string]bool{HookRebuildCablePaths: false},
		CreateChangelogs:   Bool(false),
		DispatchEvents:     Bool(true),
		ApplySaveHooks:     Bool(true),
		Branch:             "feature-x",
		Format:             FormatJSONL,
		PollInterval:       5 * time.Millisecond,
		Progress:           func(p Progress) { events = append(events, p.Event) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != JobCompleted || job.Data.RowsInserted != 1 || job.Data.RowsUpdated != 1 {
		t.Errorf("job = %+v", job)
	}
	if captured.path != "/api/plugins/turbobulk/load/" {
		t.Errorf("path = %s", captured.path)
	}
	want := map[string][]string{
		"model": {"dcim.device"}, "mode": {"upsert"}, "validation_mode": {"full"},
		"conflict_fields": {"name", "site_id"}, "conflict_constraint": {"dcim_device_unique_name_site_tenant"},
		"post_hooks": {`{"rebuild_cable_paths":false}`}, "create_changelogs": {"false"},
		"dispatch_events": {"true"}, "apply_save_hooks": {"true"}, "branch": {"feature-x"}, "format": {"jsonl"},
	}
	for key, values := range want {
		if got := captured.fields[key]; strings.Join(got, "|") != strings.Join(values, "|") {
			t.Errorf("field %s = %v, want %v", key, got, values)
		}
	}
	if _, ok := captured.fields["dry_run"]; ok {
		t.Error("dry_run sent for a real load")
	}
	if captured.filename != "devices.jsonl.gz" {
		t.Errorf("filename = %q", captured.filename)
	}
	original, _ := os.ReadFile(path)
	if !bytes.Equal(captured.fileBody, original) {
		t.Error("file body was altered in transit")
	}
	if captured.length <= 0 {
		t.Errorf("Content-Length = %d; a file upload should have a known length", captured.length)
	}
	if polls.Load() != 1 {
		t.Errorf("polls = %d", polls.Load())
	}
	if len(events) == 0 || events[0] != EventSubmitted {
		t.Errorf("events = %v", events)
	}
}

func TestLoadDefaultsOmitServerDefaultedFields(t *testing.T) {
	handler, captured, _ := submissionServer(t, `{"model":"dcim.site","rows_affected":1}`)
	client, _ := newTestClient(t, handler)
	path := writeTempJSONL(t, "sites.jsonl", `{"name":"a"}`)
	if _, err := client.Load(context.Background(), LoadRequest{Model: "dcim.site", DataPath: path, PollInterval: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if got := captured.fields["mode"]; len(got) != 1 || got[0] != "insert" {
		t.Errorf("mode = %v", got)
	}
	if got := captured.fields["validation_mode"]; len(got) != 1 || got[0] != "auto" {
		t.Errorf("validation_mode = %v", got)
	}
	for _, absent := range []string{"create_changelogs", "dispatch_events", "apply_save_hooks", "branch", "conflict_fields", "post_hooks", "format", "dry_run"} {
		if _, ok := captured.fields[absent]; ok {
			t.Errorf("%s sent although unset (server default must apply)", absent)
		}
	}
}

func TestLoadFromReaderRequiresFilenameAndStreamsChunked(t *testing.T) {
	handler, captured, _ := submissionServer(t, `{"model":"dcim.site","rows_affected":1}`)
	client, _ := newTestClient(t, handler)

	_, err := client.Load(context.Background(), LoadRequest{Model: "dcim.site", Data: strings.NewReader(`{"name":"a"}`), NoWait: true})
	if err == nil || !strings.Contains(err.Error(), "Filename") {
		t.Fatalf("expected Filename error, got %v", err)
	}

	// A reader with a known length gets a Content-Length.
	job, err := client.Load(context.Background(), LoadRequest{Model: "dcim.site", Data: strings.NewReader(`{"name":"a"}`), Filename: "sites.jsonl", NoWait: true})
	if err != nil {
		t.Fatal(err)
	}
	if job.JobID != "job-1" || job.Status != JobPending {
		t.Errorf("NoWait returned %+v", job)
	}
	if captured.length <= 0 || captured.filename != "sites.jsonl" || string(captured.fileBody) != `{"name":"a"}` {
		t.Errorf("captured = %+v", captured)
	}

	// An unknown-length reader is sent chunked.
	pr, pw := io.Pipe()
	go func() { pw.Write([]byte(`{"name":"b"}`)); pw.Close() }()
	if _, err := client.Load(context.Background(), LoadRequest{Model: "dcim.site", Data: pr, Filename: "sites.jsonl", NoWait: true}); err != nil {
		t.Fatal(err)
	}
	if captured.length != -1 || string(captured.fileBody) != `{"name":"b"}` {
		t.Errorf("chunked upload: length=%d body=%q", captured.length, captured.fileBody)
	}
}

func TestLoadInputValidation(t *testing.T) {
	client, _ := newTestClient(t, http.NotFoundHandler())
	ctx := context.Background()
	cases := []struct {
		name string
		req  LoadRequest
		want string
	}{
		{"missing model", LoadRequest{DataPath: "x"}, "model is required"},
		{"missing data", LoadRequest{Model: "dcim.site"}, "DataPath or Data is required"},
		{"both sources", LoadRequest{Model: "dcim.site", DataPath: "x", Data: strings.NewReader("")}, "not both"},
		{"missing file", LoadRequest{Model: "dcim.site", DataPath: filepath.Join(t.TempDir(), "nope.jsonl")}, "data file not found"},
		{"directory", LoadRequest{Model: "dcim.site", DataPath: t.TempDir()}, "is a directory"},
		{"bad mode", LoadRequest{Model: "dcim.site", DataPath: "x", Mode: "replace"}, "invalid mode"},
		{"bad validation", LoadRequest{Model: "dcim.site", DataPath: "x", ValidationMode: "strict"}, "invalid validation mode"},
		{"negative interval", LoadRequest{Model: "dcim.site", DataPath: "x", PollInterval: -time.Second}, "PollInterval"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.Load(ctx, tc.req)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !errors.Is(err, ErrTurboBulk) {
				t.Fatalf("got %v, want containing %q", err, tc.want)
			}
		})
	}
	if _, err := client.Delete(ctx, DeleteRequest{DataPath: "x"}); err == nil {
		t.Error("delete without model accepted")
	}
}

func TestLoadDryRunAndValidate(t *testing.T) {
	handler, captured, _ := submissionServer(t, `{"model":"dcim.site","dry_run":true,"valid":false,"rows":2,"warnings":[],"errors":[{"error_type":"not_null","message":"Required field status is missing","column":"status"}]}`)
	client, _ := newTestClient(t, handler)
	path := writeTempJSONL(t, "sites.jsonl", `{"name":"a"}`)

	job, err := client.Load(context.Background(), LoadRequest{Model: "dcim.site", DataPath: path, DryRun: true, PollInterval: time.Millisecond})
	if err != nil {
		t.Fatalf("a dry run that finds errors is not a failed job: %v", err)
	}
	if got := captured.fields["dry_run"]; len(got) != 1 || got[0] != "true" {
		t.Errorf("dry_run = %v", got)
	}
	result, ok := job.DryRunResult()
	if !ok || result.Valid || result.Rows != 2 || result.Errors[0].Column != "status" {
		t.Errorf("result = %+v", result)
	}

	validation, err := client.Validate(context.Background(), LoadRequest{Model: "dcim.site", DataPath: path, Mode: ModeUpsert, ConflictFields: []string{"slug"}, PollInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if validation.Valid || !errors.Is(validation.Err(), ErrValidation) {
		t.Errorf("validation = %+v err=%v", validation, validation.Err())
	}
	if got := captured.fields["mode"]; got[0] != "upsert" {
		t.Error("Validate must forward the load mode")
	}
}

func TestLoadFailedJobReturnsJobFailedError(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
			w.Write([]byte(`{"job_id":"job-1","status":"pending"}`))
			return
		}
		w.Write([]byte(`{"job_id":"job-1","status":"failed","error":"BulkOperationError: Duplicate key","data":{"model":"dcim.site","success":false,"error":{"error_type":"unique","message":"Duplicate key: (slug)=(a) already exists","constraint":"dcim_site_slug_key","suggestion":"Use upsert mode to update existing rows"}}}`))
	})
	client, _ := newTestClient(t, handler)
	path := writeTempJSONL(t, "sites.jsonl", `{"name":"a"}`)
	_, err := client.Load(context.Background(), LoadRequest{Model: "dcim.site", DataPath: path, PollInterval: time.Millisecond})
	var ferr *JobFailedError
	if !errors.As(err, &ferr) || ferr.ErrorType() != ErrorTypeUnique || !strings.Contains(err.Error(), "Use upsert mode") {
		t.Fatalf("got %T %v", err, err)
	}
}

func TestLoadRejectedSubmissionIsNotRetried(t *testing.T) {
	var posts atomic.Int32
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		posts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}), WithRetry(RetryPolicy{MaxAttempts: 5, Statuses: []int{503}, RetryTransportErrors: true}))
	path := writeTempJSONL(t, "sites.jsonl", `{"name":"a"}`)
	_, err := client.Load(context.Background(), LoadRequest{Model: "dcim.site", DataPath: path})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 503 {
		t.Fatalf("got %v", err)
	}
	if posts.Load() != 1 {
		t.Errorf("upload was retried %d times; uploads must be sent once", posts.Load())
	}
}

func TestLoadWritesDisabledAndPermissionErrors(t *testing.T) {
	path := writeTempJSONL(t, "sites.jsonl", `{"name":"a"}`)
	for _, tc := range []struct {
		body string
		is   error
	}{
		{`{"detail":"TurboBulk write operations are disabled. Set 'enable_writes' to True in PLUGINS_CONFIG to enable."}`, ErrWritesDisabled},
		{`{"detail":"User lacks permission: dcim.add_site"}`, ErrPermissionDenied},
		{`{"detail":"This API token is read-only (write_enabled=False) and cannot perform bulk write operations."}`, ErrPermissionDenied},
	} {
		client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(tc.body))
		}))
		_, err := client.Load(context.Background(), LoadRequest{Model: "dcim.site", DataPath: path})
		if !errors.Is(err, tc.is) {
			t.Errorf("%s: got %v", tc.body, err)
		}
	}
}

func TestDeleteSendsFields(t *testing.T) {
	handler, captured, _ := submissionServer(t, `{"model":"dcim.site","rows_affected":3,"rows_deleted":3,"fks_nullified":1}`)
	client, _ := newTestClient(t, handler)
	path := writeTempJSONL(t, "ids.jsonl", `{"slug":"a"}`)
	job, err := client.Delete(context.Background(), DeleteRequest{
		Model:              "dcim.site",
		DataPath:           path,
		KeyFields:          []string{"slug"},
		CascadeNullableFKs: Bool(false),
		CreateChangelogs:   Bool(true),
		DispatchEvents:     Bool(false),
		PostHooks:          map[string]bool{HookRebuildSearchIndex: false},
		Branch:             "b",
		DryRun:             true,
		PollInterval:       time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if captured.path != "/api/plugins/turbobulk/delete/" || job.Data.RowsDeleted != 3 || job.Data.FKsNullified != 1 {
		t.Errorf("path=%s job=%+v", captured.path, job.Data)
	}
	want := map[string]string{
		"model": "dcim.site", "key_fields": "slug", "cascade_nullable_fks": "false", "create_changelogs": "true",
		"dispatch_events": "false", "post_hooks": `{"rebuild_search_index":false}`, "branch": "b", "dry_run": "true",
	}
	for key, value := range want {
		if got := captured.fields[key]; len(got) != 1 || got[0] != value {
			t.Errorf("field %s = %v, want %q", key, got, value)
		}
	}
	// Defaults are left to the server.
	handler, captured, _ = submissionServer(t, `{"rows_deleted":0}`)
	client, _ = newTestClient(t, handler)
	if _, err := client.Delete(context.Background(), DeleteRequest{Model: "dcim.site", DataPath: path, NoWait: true}); err != nil {
		t.Fatal(err)
	}
	for _, absent := range []string{"cascade_nullable_fks", "create_changelogs", "key_fields", "dry_run"} {
		if _, ok := captured.fields[absent]; ok {
			t.Errorf("%s sent although unset", absent)
		}
	}
}

func TestSubmissionWithoutJobIDWhenWaiting(t *testing.T) {
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		w.Write([]byte(`{"status":"pending","message":"odd"}`))
	}))
	path := writeTempJSONL(t, "sites.jsonl", `{"name":"a"}`)
	_, err := client.Load(context.Background(), LoadRequest{Model: "dcim.site", DataPath: path})
	if err == nil || !strings.Contains(err.Error(), "no job_id") {
		t.Fatalf("got %v", err)
	}
}

func TestMultipartFilenameEscaping(t *testing.T) {
	src := &uploadSource{filename: `we"ird\name.jsonl`, size: 1, reader: strings.NewReader("x")}
	body, contentType, length, err := buildMultipart([]formField{{"model", "dcim.site"}}, src)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(body)
	if int64(len(data)) != length {
		t.Errorf("length %d != %d", len(data), length)
	}
	_, params, _ := mime.ParseMediaType(contentType)
	reader := multipart.NewReader(bytes.NewReader(data), params["boundary"])
	var names []string
	for {
		part, err := reader.NextPart()
		if err != nil {
			break
		}
		if part.FormName() == "file" {
			names = append(names, part.FileName())
		}
	}
	if len(names) != 1 || names[0] != `we"ird\name.jsonl` {
		t.Errorf("filename round trip = %q", names)
	}
}
