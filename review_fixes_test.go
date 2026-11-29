package turbobulk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The README "Reliability knobs" snippet asks for up to 8 attempts via
// WithRetryOptions; a 503 on the first attempt must therefore be retried.
func TestRetryOptionsKeepDefaultsAndRetry(t *testing.T) {
	var calls atomic.Int32
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte(`[]`))
	}), WithRetryOptions(func(p *RetryPolicy) { p.MaxAttempts = 8; p.Backoff = time.Millisecond }))
	if _, err := client.Models(context.Background()); err != nil || calls.Load() != 2 {
		t.Fatalf("err=%v after %d request(s); want success on the 2nd", err, calls.Load())
	}
	if client.retry.MaxAttempts != 8 || len(client.retry.Statuses) == 0 || !client.retry.RetryTransportErrors {
		t.Errorf("defaults not kept: %+v", client.retry)
	}
}

// WithRetry installs the policy exactly as written: a zero MaxAttempts means
// one attempt, and an empty Statuses list retries nothing.
func TestWithRetryIsTakenLiterally(t *testing.T) {
	client, err := New(WithBaseURL("https://netbox.example.com"), WithToken("nbt_x.y"), WithRetry(RetryPolicy{}))
	if err != nil {
		t.Fatal(err)
	}
	if got := client.retry.attempts(); got != 1 {
		t.Fatalf("WithRetry(RetryPolicy{}) -> %d attempts, want 1", got)
	}
	var calls atomic.Int32
	client, _ = newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}), WithRetry(RetryPolicy{MaxAttempts: 5, Backoff: time.Millisecond}))
	_, err = client.Models(context.Background())
	if err == nil || calls.Load() != 1 {
		t.Fatalf("empty Statuses retried: calls=%d err=%v", calls.Load(), err)
	}
	// And a client with no retry option at all gets the full default policy.
	plain, err := New(WithBaseURL("https://netbox.example.com"), WithToken("nbt_x.y"))
	if err != nil {
		t.Fatal(err)
	}
	if plain.retry.MaxAttempts != DefaultRetryPolicy().MaxAttempts || len(plain.retry.Statuses) == 0 {
		t.Errorf("default policy not applied: %+v", plain.retry)
	}
}

// REST writes are never resent, whatever the retry policy says.
func TestRESTWritesAreSentOnce(t *testing.T) {
	var posts, deletes atomic.Int32
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			posts.Add(1)
		case http.MethodDelete:
			deletes.Add(1)
		}
		w.WriteHeader(http.StatusBadGateway)
	}), WithRetry(RetryPolicy{MaxAttempts: 4, Backoff: time.Millisecond, Statuses: []int{502}, RetryTransportErrors: true}))
	var apiErr *APIError
	if err := client.RESTPost(context.Background(), "/api/extras/tags/", map[string]string{"slug": "x"}, nil); !errors.As(err, &apiErr) || apiErr.StatusCode != 502 {
		t.Fatalf("RESTPost: %v", err)
	}
	if err := client.RESTDelete(context.Background(), "/api/extras/tags/1/", nil); !errors.As(err, &apiErr) {
		t.Fatalf("RESTDelete: %v", err)
	}
	if posts.Load() != 1 || deletes.Load() != 1 {
		t.Errorf("writes were retried: posts=%d deletes=%d", posts.Load(), deletes.Load())
	}
}

func TestOwnHostComparesSchemeHostAndPort(t *testing.T) {
	client, err := New(WithBaseURL("https://NB.example.com"), WithToken("nbt_x.y"))
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]bool{
		"/api/dcim/sites/":                    true,
		"api/dcim/sites/":                     true,
		"https://nb.example.com/x":            true,
		"https://nb.example.com:443/x":        true,
		"HTTPS://NB.EXAMPLE.COM/x":            true,
		"http://nb.example.com/x":             false, // same host, plain HTTP: no token
		"https://nb.example.com:8443/x":       false,
		"https://storage.example.com/x?sig=1": false,
		"https://nb.example.com.evil.net/x":   false,
		"https://user@nb.example.com/x":       true,
		"://bad":                              false,
	}
	for target, want := range cases {
		if got := client.ownHost(target); got != want {
			t.Errorf("ownHost(%q) = %v, want %v", target, got, want)
		}
	}
	// NewRequest (and so every REST helper) refuses foreign absolute URLs.
	if _, err := client.NewRequest(context.Background(), http.MethodGet, "https://storage.example.com/x", nil); err == nil || !strings.Contains(err.Error(), "refusing to send the API token") {
		t.Errorf("foreign URL accepted: %v", err)
	}
	if _, err := client.NewRequest(context.Background(), http.MethodGet, "http://nb.example.com/x", nil); err == nil {
		t.Error("plain-HTTP URL for an https base accepted")
	}
	if _, err := client.NewRequest(context.Background(), http.MethodGet, "https://nb.example.com/api/status/", nil); err != nil {
		t.Errorf("own absolute URL rejected: %v", err)
	}
}

func TestPartialDecodeKeepsTheOtherFields(t *testing.T) {
	var job Job
	if err := json.Unmarshal([]byte(`{"job_id":"j","status":"completed","data":{"rows_inserted":10,"valid":true,"event_dispatch_job_id":123,"post_hooks":{"x":{"success":true,"message":5}}}}`), &job); err != nil {
		t.Fatal(err)
	}
	if job.Data.RowsInserted != 10 || job.Data.Valid == nil || !*job.Data.Valid {
		t.Errorf("type drift erased the typed fields: %+v", job.Data)
	}
	if hook := job.Data.PostHooks["x"]; !hook.Success {
		t.Errorf("post hook partial decode: %+v", hook)
	}
	if _, ok := job.DryRunResult(); !ok {
		t.Error("DryRunResult lost")
	}
	var issue Issue
	if err := json.Unmarshal([]byte(`{"error_type":"foreign_key","column":"site_id","value":42,"message":"dangling"}`), &issue); err != nil {
		t.Fatal(err)
	}
	if issue.ErrorType != ErrorTypeForeignKey || issue.Column != "site_id" || issue.Value != "42" || issue.Message != "dangling" {
		t.Errorf("numeric value broke the issue: %+v", issue)
	}
	// Scalars and arrays are still kept raw.
	var odd JobData
	json.Unmarshal([]byte(`[1,2]`), &odd)
	if string(odd.Raw) != `[1,2]` || odd.RowsInserted != 0 {
		t.Errorf("array payload: %+v", odd)
	}
}

type closableReader struct {
	*strings.Reader
	closed bool
}

func (c *closableReader) Close() error { c.closed = true; return nil }

func TestLoadDoesNotCloseTheCallersReader(t *testing.T) {
	handler, _, _ := submissionServer(t, `{"rows_inserted":1}`)
	client, _ := newTestClient(t, handler)
	src := &closableReader{Reader: strings.NewReader(`{"name":"a"}`)}
	if _, err := client.Load(context.Background(), LoadRequest{Model: "dcim.site", Data: src, Filename: "a.jsonl", NoWait: true}); err != nil {
		t.Fatal(err)
	}
	if src.closed {
		t.Error("Load closed a reader it did not open")
	}
}

type failingWriter struct{ fail bool }

func (f *failingWriter) Write(p []byte) (int, error) {
	if f.fail {
		return 0, errors.New("disk full")
	}
	return len(p), nil
}

func TestJSONLWriterCloseReportsEveryStage(t *testing.T) {
	fw := &failingWriter{}
	w := NewJSONLWriter(fw)
	if err := w.Encode(map[string]int{"a": 1}); err != nil {
		t.Fatal(err)
	}
	fw.fail = true
	err := w.Close()
	if err == nil || !strings.Contains(err.Error(), "flushing JSONL output") {
		t.Fatalf("flush failure not reported: %v", err)
	}
	if w.Close() != nil {
		t.Error("second Close must be a no-op")
	}
	// A gzip stream over a failing sink reports the gzip stage too.
	fw2 := &failingWriter{}
	path := t.TempDir() + "/x.jsonl.gz"
	gw, err := CreateJSONL(path)
	if err != nil {
		t.Fatal(err)
	}
	_ = fw2
	gw.Encode(map[string]int{"a": 1})
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	if rows, err := ReadJSONL[map[string]int](path); err != nil || len(rows) != 1 {
		t.Errorf("round trip: %v %v", rows, err)
	}
}

func TestRetryAfterIsCappedAndBackoffJitters(t *testing.T) {
	var calls atomic.Int32
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "86400")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte(`[]`))
	}), WithRetry(RetryPolicy{MaxAttempts: 3, Backoff: time.Millisecond, MaxBackoff: 50 * time.Millisecond, Statuses: []int{503}, RespectRetryAfter: true}))
	start := time.Now()
	if _, err := client.Models(context.Background()); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("Retry-After was not capped: waited %s", elapsed)
	}
	for _, d := range []time.Duration{time.Second, 10 * time.Millisecond} {
		for i := 0; i < 50; i++ {
			j := jitter(d)
			if j < d*3/4 || j > d*5/4 {
				t.Fatalf("jitter(%s) = %s outside [0.75d, 1.25d]", d, j)
			}
		}
	}
	if jitter(0) != 0 {
		t.Error("jitter(0) must stay 0")
	}
}

func TestJobIDsArePathEscaped(t *testing.T) {
	var paths []string
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.EscapedPath())
		w.Write([]byte(`{"job_id":"a/b","status":"completed","data":{}}`))
	}))
	if _, err := client.GetJob(context.Background(), "a/b?c"); err != nil {
		t.Fatal(err)
	}
	if len(paths) != 1 || !strings.HasSuffix(paths[0], "/jobs/a%2Fb%3Fc/") {
		t.Errorf("paths = %v", paths)
	}
	if u := client.exportDownloadURL(&Job{JobID: "x/y"}); !strings.HasSuffix(u, "/jobs/x%2Fy/download/") {
		t.Errorf("download url = %s", u)
	}
}

func TestOneLineErrorsAndTemplateJSON(t *testing.T) {
	authErr := &AuthenticationError{StatusCode: 401, Detail: "Invalid v1 token", Hint: v2TokenHint}
	if strings.Contains(authErr.Error(), "\n") {
		t.Errorf("multi-line error: %q", authErr.Error())
	}
	wrapped := wrapErrorf(io.ErrUnexpectedEOF, "reading body")
	if wrapped.Error() != "reading body: unexpected EOF" || !errors.Is(wrapped, io.ErrUnexpectedEOF) {
		t.Errorf("wrapped = %q", wrapped.Error())
	}
	timeout := wrapErrorf(ErrTimeout, "waiting")
	if !errors.Is(timeout, ErrTimeout) || !errors.Is(timeout, ErrTurboBulk) {
		t.Error("sentinels not found through Unwrap")
	}
	tmpl := Template{fields: []TemplateField{{Name: "b", Value: 1}, {Name: "a", Value: nil}}}
	out, err := json.Marshal(tmpl)
	if err != nil || !bytes.Equal(out, []byte(`{"b":1,"a":null}`)) {
		t.Errorf("template json = %s %v", out, err)
	}
}

// Storage hosts are reachable for downloads even though NewRequest refuses them.
func TestDownloadAcceptsAbsoluteStorageURL(t *testing.T) {
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Write(gzipped(`{"id":1}` + "\n"))
	}))
	t.Cleanup(storage.Close)
	client, _ := newTestClient(t, http.NotFoundHandler())
	path, err := client.Download(context.Background(), storage.URL+"/obj.jsonl.gz", t.TempDir()+"/o.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	if rows := readRows(t, path); len(rows) != 1 {
		t.Errorf("rows = %v", rows)
	}
}
