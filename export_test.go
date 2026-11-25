package turbobulk

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func gzipped(s string) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	w.Write([]byte(s))
	w.Close()
	return buf.Bytes()
}

// exportServer serves the export flow: POST /export/ answers per the request's
// mode, the job completes on first poll, and the download endpoint streams a
// gzipped JSONL body.
type exportServer struct {
	t         *testing.T
	posts     []map[string]any
	download  []byte
	cacheHit  bool
	notMod    bool
	cacheOnly bool
	// redirect makes the download endpoint 302 to /storage/file; envelope makes
	// it answer with a JSON {"download_url"} envelope instead.
	redirect, envelope bool
	storageAuth        atomic.Value
	jobDownloadURL     string
	// storage is a separate server standing in for object storage; the token
	// must never reach it.
	storage *httptest.Server
}

func (s *exportServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/plugins/turbobulk/export/":
			var body map[string]any
			json.NewDecoder(r.Body).Decode(&body)
			s.posts = append(s.posts, body)
			if r.Header.Get("Content-Type") != "application/json" {
				s.t.Errorf("export content type = %q", r.Header.Get("Content-Type"))
			}
			w.Header().Set("Content-Type", "application/json")
			switch {
			case s.notMod:
				w.WriteHeader(http.StatusNotModified)
			case s.cacheHit:
				w.Write([]byte(`{"status":"completed","cached":true,"cache_key":"k1","cache_version":"v7","cache_created_at":"2026-11-24T10:00:00Z","download_url":"/api/plugins/turbobulk/cache/k1/download/","file_size_bytes":123,"row_count":5,"model":"dcim.site"}`))
			case s.cacheOnly:
				w.Write([]byte(`{"cached":false,"data_changed":true,"message":"Cache invalidated or not found, call again to generate"}`))
			default:
				w.WriteHeader(http.StatusAccepted)
				w.Write([]byte(`{"job_id":"job-1","status":"pending","cached":false,"status_url":"/api/plugins/turbobulk/jobs/job-1/","message":"Bulk export job submitted for dcim.site"}`))
			}
		case r.URL.Path == "/api/plugins/turbobulk/jobs/job-1/":
			w.Header().Set("Content-Type", "application/json")
			dl := s.jobDownloadURL
			if dl == "" {
				dl = `"/api/plugins/turbobulk/jobs/job-1/download/"`
			}
			w.Write([]byte(`{"job_id":"job-1","name":"Bulk Export","status":"completed","duration_seconds":0.3,"download_url":` + dl + `,"data":{"model":"dcim.site","rows_exported":5,"file_path":"turbobulk/exports/x.jsonl.gz","file_size_bytes":123,"cache_stored":true,"cache_key":"k1","cache_version":"v7"}}`))
		case strings.HasSuffix(r.URL.Path, "/download/"):
			if r.Header.Get("Authorization") == "" {
				w.WriteHeader(401)
				return
			}
			if accept := r.Header.Get("Accept"); strings.Contains(accept, "application/json") {
				s.t.Errorf("download request asked for JSON (Accept=%q); the server would answer with an envelope", accept)
			}
			switch {
			case s.redirect:
				http.Redirect(w, r, s.storage.URL+"/file", http.StatusFound)
			case s.envelope:
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte(`{"download_url":"` + s.storage.URL + `/file"}`))
			default:
				w.Header().Set("Content-Disposition", `attachment; filename="export_job-1.jsonl.gz"`)
				w.Write(s.download)
			}
		default:
			http.NotFound(w, r)
		}
	})
}

func newExportServer(t *testing.T) *exportServer {
	s := &exportServer{t: t, download: gzipped(`{"id":1,"name":"a"}` + "\n" + `{"id":2,"name":"b"}` + "\n")}
	s.storage = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.storageAuth.Store(r.Header.Get("Authorization"))
		w.Write(s.download)
	}))
	t.Cleanup(s.storage.Close)
	return s
}

func readRows(t *testing.T, path string) []map[string]any {
	t.Helper()
	rows, err := ReadJSONL[map[string]any](path)
	if err != nil {
		t.Fatalf("ReadJSONL(%s): %v", path, err)
	}
	return rows
}

func TestExportJobPathDownloadsAndLiftsCacheFields(t *testing.T) {
	srv := newExportServer(t)
	client, _ := newTestClient(t, srv.handler())
	out := filepath.Join(t.TempDir(), "nested", "sites.jsonl.gz")
	var events []ProgressEvent
	result, err := client.Export(context.Background(), ExportRequest{
		Model:               "dcim.site",
		Filters:             map[string]any{"status": "active", "site_id": 3},
		Fields:              []string{"id", "name"},
		IncludeCustomFields: Bool(false),
		OutputPath:          out,
		PollInterval:        time.Millisecond,
		Progress:            func(p Progress) { events = append(events, p.Event) },
	})
	if err != nil {
		t.Fatal(err)
	}
	post := srv.posts[0]
	if post["model"] != "dcim.site" || post["format"] != "jsonl" || post["include_custom_fields"] != false {
		t.Errorf("post = %v", post)
	}
	if _, ok := post["include_tags"]; ok {
		t.Error("include_tags sent although unset")
	}
	if filters := post["filters"].(map[string]any); filters["status"] != "active" || filters["site_id"] != float64(3) {
		t.Errorf("filters = %v", filters)
	}
	if result.StatusCode != 202 || result.Cached || result.JobID != "job-1" || result.Job == nil {
		t.Errorf("result = %+v", result)
	}
	if result.RowCount != 5 || !result.RowCountReported || result.FileSizeBytes != 123 {
		t.Errorf("counts: %+v", result)
	}
	if result.CacheKey != "k1" || result.CacheVersion != "v7" || result.CacheStored == nil || !*result.CacheStored {
		t.Errorf("cache fields not lifted from the job: %+v", result)
	}
	if result.Path != out {
		t.Errorf("Path = %s", result.Path)
	}
	if rows := readRows(t, out); len(rows) != 2 || rows[1]["name"] != "b" {
		t.Errorf("rows = %v", rows)
	}
	if _, err := os.Stat(out + ".part"); !errors.Is(err, os.ErrNotExist) {
		t.Error(".part file left behind")
	}
	wantEvents := []ProgressEvent{EventCacheMiss, EventStatusChange, EventCompleted, EventExportReady, EventDownloading, EventSaved}
	if strings.Join(eventNames(events), ",") != strings.Join(eventNames(wantEvents), ",") {
		t.Errorf("events = %v", events)
	}
}

func eventNames(events []ProgressEvent) []string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i] = string(e)
	}
	return out
}

func TestExportCacheHitDownloadsToTempFile(t *testing.T) {
	srv := newExportServer(t)
	srv.cacheHit = true
	client, _ := newTestClient(t, srv.handler())
	result, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(result.Path) })
	if !result.Cached || result.StatusCode != 200 || result.CacheKey != "k1" || result.CacheVersion != "v7" || result.RowCount != 5 {
		t.Errorf("result = %+v", result)
	}
	if result.CacheCreatedAt == nil || result.Job != nil {
		t.Error("cache hit shape")
	}
	if !strings.HasSuffix(result.Path, ".jsonl.gz") {
		t.Errorf("temp path = %s", result.Path)
	}
	if rows := readRows(t, result.Path); len(rows) != 2 {
		t.Errorf("rows = %v", rows)
	}
}

func TestExportNotModifiedEchoesClientCache(t *testing.T) {
	srv := newExportServer(t)
	srv.notMod = true
	client, _ := newTestClient(t, srv.handler())
	result, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", ClientCacheKey: "k1", ClientCacheVersion: "v7"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.NotModified || !result.Cached || result.StatusCode != 304 || result.CacheKey != "k1" || result.CacheVersion != "v7" || result.Path != "" {
		t.Errorf("result = %+v", result)
	}
	post := srv.posts[0]
	if post["client_cache_key"] != "k1" || post["client_cache_version"] != "v7" {
		t.Errorf("client cache fields not sent: %v", post)
	}
}

func TestCheckExportCache(t *testing.T) {
	srv := newExportServer(t)
	srv.cacheOnly = true
	client, _ := newTestClient(t, srv.handler())
	result, err := client.CheckExportCache(context.Background(), ExportRequest{Model: "dcim.site", Format: FormatParquet})
	if err != nil {
		t.Fatal(err)
	}
	if result.Cached || !result.DataChanged || result.Path != "" || result.Job != nil {
		t.Errorf("result = %+v", result)
	}
	post := srv.posts[0]
	if post["check_cache_only"] != true || post["format"] != "parquet" {
		t.Errorf("post = %v", post)
	}
	if _, ok := post["force_refresh"]; ok {
		t.Error("force_refresh sent")
	}
}

func TestExportForceRefreshAndBranchAndNoWait(t *testing.T) {
	srv := newExportServer(t)
	client, _ := newTestClient(t, srv.handler())
	result, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", ForceRefresh: true, Branch: "b1", NoWait: true})
	if err != nil {
		t.Fatal(err)
	}
	if result.JobID != "job-1" || result.Job != nil || result.Path != "" || result.Status != JobPending {
		t.Errorf("NoWait result = %+v", result)
	}
	post := srv.posts[0]
	if post["force_refresh"] != true || post["branch"] != "b1" {
		t.Errorf("post = %v", post)
	}
	// Finish it by hand: wait, then download the job's file.
	job, err := client.WaitForJob(context.Background(), result.JobID, WaitOptions{PollInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	path, err := client.DownloadJob(context.Background(), job, filepath.Join(t.TempDir(), "x.jsonl.gz"))
	if err != nil {
		t.Fatal(err)
	}
	if rows := readRows(t, path); len(rows) != 2 {
		t.Errorf("rows = %v", rows)
	}
	if _, err := client.DownloadJob(context.Background(), &Job{JobID: "j", Status: JobRunning}, ""); err == nil {
		t.Error("downloading a running job accepted")
	}
}

func TestExportNoDownload(t *testing.T) {
	srv := newExportServer(t)
	client, _ := newTestClient(t, srv.handler())
	result, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", NoDownload: true, PollInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if result.Path != "" || result.DownloadURL == "" || result.Job == nil {
		t.Errorf("result = %+v", result)
	}
	path, err := client.Download(context.Background(), result.DownloadURL, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(path) })
	if !strings.HasSuffix(path, ".jsonl.gz") {
		t.Errorf("inferred suffix: %s", path)
	}
}

func TestExportDownloadFollowsRedirectWithoutCredentials(t *testing.T) {
	for _, mode := range []string{"redirect", "envelope"} {
		t.Run(mode, func(t *testing.T) {
			srv := newExportServer(t)
			srv.redirect = mode == "redirect"
			srv.envelope = mode == "envelope"
			client, _ := newTestClient(t, srv.handler())
			var events []ProgressEvent
			result, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", PollInterval: time.Millisecond, Progress: func(p Progress) { events = append(events, p.Event) }})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.Remove(result.Path) })
			if auth, _ := srv.storageAuth.Load().(string); auth != "" {
				t.Errorf("Authorization header %q leaked to storage", auth)
			}
			if rows := readRows(t, result.Path); len(rows) != 2 {
				t.Errorf("rows = %v", rows)
			}
			var redirected bool
			for _, e := range events {
				if e == EventRedirect {
					redirected = true
				}
			}
			if !redirected {
				t.Error("no redirect event")
			}
		})
	}
}

func TestExportDownloadStorageErrorIsNotAuthError(t *testing.T) {
	srv := newExportServer(t)
	srv.redirect = true
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`<Error><Code>AccessDenied</Code></Error>`))
	}))
	t.Cleanup(storage.Close)
	// Redirect to the external storage server rather than the local path.
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/download/") {
			http.Redirect(w, r, storage.URL+"/obj", http.StatusFound)
			return
		}
		srv.handler().ServeHTTP(w, r)
	})
	client, _ := newTestClient(t, handler)
	_, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", PollInterval: time.Millisecond})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 403 || !strings.Contains(apiErr.Body, "AccessDenied") {
		t.Fatalf("got %T %v", err, err)
	}
	if errors.Is(err, ErrAuthentication) {
		t.Error("a storage 403 is not a NetBox authentication failure")
	}
}

func TestExportDownloadRedirectLoopIsBounded(t *testing.T) {
	srv := newExportServer(t)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/download/") || r.URL.Path == "/loop" {
			http.Redirect(w, r, "/loop", http.StatusFound)
			return
		}
		srv.handler().ServeHTTP(w, r)
	})
	client, _ := newTestClient(t, handler)
	_, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", PollInterval: time.Millisecond})
	if err == nil || !strings.Contains(err.Error(), "redirects") {
		t.Fatalf("got %v", err)
	}
}

func TestExportInterruptedDownloadLeavesNoFile(t *testing.T) {
	srv := newExportServer(t)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/download/") {
			w.Header().Set("Content-Length", "100000")
			w.Write(bytes.Repeat([]byte("x"), 10))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			hj, _ := w.(http.Hijacker)
			conn, _, _ := hj.Hijack()
			conn.Close()
			return
		}
		srv.handler().ServeHTTP(w, r)
	})
	client, _ := newTestClient(t, handler)
	out := filepath.Join(t.TempDir(), "out.jsonl.gz")
	_, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", OutputPath: out, PollInterval: time.Millisecond})
	if !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v", err)
	}
	for _, p := range []string{out, out + ".part"} {
		if _, statErr := os.Stat(p); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("%s exists after an interrupted download", p)
		}
	}
}

func TestExportLegacyFileURLAndFallbackDownloadURL(t *testing.T) {
	// Older servers report data.file_url and no top-level download_url.
	srv := newExportServer(t)
	srv.jobDownloadURL = "null"
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/plugins/turbobulk/jobs/job-1/" {
			w.Write([]byte(`{"job_id":"job-1","status":"completed","data":{"model":"dcim.site","rows_exported":2,"file_url":"/api/plugins/turbobulk/jobs/job-1/download/"}}`))
			return
		}
		srv.handler().ServeHTTP(w, r)
	})
	client, _ := newTestClient(t, handler)
	result, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", PollInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(result.Path) })
	if result.RowCount != 2 || result.CacheKey != "" || result.CacheStored != nil {
		t.Errorf("result = %+v", result)
	}

	// No URL anywhere: construct the job download endpoint.
	handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/plugins/turbobulk/jobs/job-1/" {
			w.Write([]byte(`{"job_id":"job-1","status":"completed","data":{"model":"dcim.site","rows_exported":2}}`))
			return
		}
		srv.handler().ServeHTTP(w, r)
	})
	client, _ = newTestClient(t, handler)
	result, err = client.Export(context.Background(), ExportRequest{Model: "dcim.site", PollInterval: time.Millisecond, NoDownload: true})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(result.DownloadURL, "/api/plugins/turbobulk/jobs/job-1/download/") {
		t.Errorf("DownloadURL = %s", result.DownloadURL)
	}
}

func TestExportInvalidFilterIsAPIError(t *testing.T) {
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(400)
		w.Write([]byte(`{"error":"Filtering on users.token.key is not permitted","error_type":"invalid_filter"}`))
	}))
	_, err := client.Export(context.Background(), ExportRequest{Model: "users.token", Filters: map[string]any{"key": "x"}})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorType != ErrorTypeInvalidFilter {
		t.Fatalf("got %v", err)
	}
}

func TestExportInputValidation(t *testing.T) {
	client, _ := newTestClient(t, http.NotFoundHandler())
	if _, err := client.Export(context.Background(), ExportRequest{}); err == nil {
		t.Error("missing model accepted")
	}
	if _, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", Format: "csv"}); err == nil {
		t.Error("bad format accepted")
	}
	if _, err := client.Download(context.Background(), "", ""); err == nil {
		t.Error("empty download URL accepted")
	}
}

func TestSniffDownloadEnvelope(t *testing.T) {
	mk := func(body []byte) *http.Response {
		req, _ := http.NewRequest(http.MethodGet, "http://x/download/", nil)
		return &http.Response{Body: io.NopCloser(bytes.NewReader(body)), Request: req}
	}
	url, body, err := sniffDownloadEnvelope(mk([]byte(`{"download_url":"https://s3/x?sig=1"}`)))
	if err != nil || url != "https://s3/x?sig=1" {
		t.Fatalf("envelope: %q %v", url, err)
	}
	body.Close()
	// A single JSONL row is not an envelope and must be fully preserved.
	row := []byte(`{"id":1,"name":"only"}` + "\n")
	url, body, err = sniffDownloadEnvelope(mk(row))
	if err != nil || url != "" {
		t.Fatalf("row: %q %v", url, err)
	}
	rest, _ := io.ReadAll(body)
	if !bytes.Equal(rest, row) {
		t.Errorf("body not preserved: %q", rest)
	}
	// gzip bytes are never an envelope.
	url, body, _ = sniffDownloadEnvelope(mk(gzipped("x")))
	if url != "" {
		t.Error("gzip mistaken for envelope")
	}
	body.Close()
	// Oversized bodies are not sniffed.
	big := bytes.Repeat([]byte("a"), maxEnvelopeBytes+10)
	url, body, _ = sniffDownloadEnvelope(mk(big))
	rest, _ = io.ReadAll(body)
	if url != "" || len(rest) != len(big) {
		t.Error("large body mishandled")
	}
}

// Older servers (before cache versioning) answer cache hits without
// cache_version / cache_created_at and report jobs without cache_* keys. The
// client must degrade gracefully rather than fail or invent values.
func TestExportOlderServerShapes(t *testing.T) {
	srv := newExportServer(t)
	hitWithoutVersion := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/plugins/turbobulk/export/" {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"status":"completed","cached":true,"cache_key":"k1","download_url":"/api/plugins/turbobulk/cache/k1/download/","file_size_bytes":123,"row_count":5,"model":"dcim.site"}`))
			return
		}
		srv.handler().ServeHTTP(w, r)
	})
	client, _ := newTestClient(t, hitWithoutVersion)
	result, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", NoDownload: true})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Cached || result.CacheKey != "k1" || result.CacheVersion != "" || result.CacheCreatedAt != nil || result.RowCount != 5 {
		t.Errorf("older cache hit = %+v", result)
	}

	// A job that did not store a cache entry must not report a key/version.
	notStored := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/plugins/turbobulk/jobs/job-1/" {
			w.Write([]byte(`{"job_id":"job-1","status":"completed","download_url":"/api/plugins/turbobulk/jobs/job-1/download/","data":{"model":"dcim.site","rows_exported":5,"cache_stored":false}}`))
			return
		}
		srv.handler().ServeHTTP(w, r)
	})
	client, _ = newTestClient(t, notStored)
	result, err = client.Export(context.Background(), ExportRequest{Model: "dcim.site", NoDownload: true, PollInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if result.CacheKey != "" || result.CacheVersion != "" || result.CacheStored == nil || *result.CacheStored || result.RowCount != 5 {
		t.Errorf("not-stored job = %+v", result)
	}
}

// The token is decided by host, not by hop: a job whose download_url names the
// storage host directly gets no Authorization header on the very first request,
// and a storage redirect back to NetBox is credentialed again.
func TestDownloadCredentialFollowsHost(t *testing.T) {
	srv := newExportServer(t)
	var netbox *httptest.Server
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`<Error><Code>InvalidArgument</Code><Message>Only one auth mechanism allowed</Message></Error>`))
			return
		}
		switch r.URL.Path {
		case "/direct":
			w.Write(srv.download)
		case "/bounce":
			http.Redirect(w, r, netbox.URL+"/api/plugins/turbobulk/jobs/job-1/download/?stream=true", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(storage.Close)

	var jobURL atomic.Value
	jobURL.Store(storage.URL + "/direct")
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/plugins/turbobulk/jobs/job-1/" {
			w.Write([]byte(`{"job_id":"job-1","status":"completed","download_url":"` + jobURL.Load().(string) + `","data":{"model":"dcim.site","rows_exported":2}}`))
			return
		}
		srv.handler().ServeHTTP(w, r)
	})
	client, server := newTestClient(t, handler)
	netbox = server

	// download_url straight to storage: no token on the first request.
	result, err := client.Export(context.Background(), ExportRequest{Model: "dcim.site", PollInterval: time.Millisecond})
	if err != nil {
		t.Fatalf("direct storage URL: %v", err)
	}
	t.Cleanup(func() { os.Remove(result.Path) })
	if len(readRows(t, result.Path)) != 2 {
		t.Error("direct download content")
	}

	// Storage bouncing back to NetBox: the NetBox leg carries the token again
	// (the download endpoint 401s without it).
	jobURL.Store(storage.URL + "/bounce")
	result, err = client.Export(context.Background(), ExportRequest{Model: "dcim.site", PollInterval: time.Millisecond, ForceRefresh: true})
	if err != nil {
		t.Fatalf("bounce back to NetBox: %v", err)
	}
	t.Cleanup(func() { os.Remove(result.Path) })
	if len(readRows(t, result.Path)) != 2 {
		t.Error("bounced download content")
	}
}
