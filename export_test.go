package turbobulk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go/internal/testutil"
)

func TestExportSendsJSONBodyWithDefaults(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"cached":false,"data_changed":true}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.Export(context.Background(), "dcim.device", WithCheckCacheOnly())
	if err != nil {
		t.Fatalf("Export: %v", err)
	}

	rec := srv.Last(t)
	if rec.Method != http.MethodPost {
		t.Errorf("method = %q, want POST", rec.Method)
	}
	if ct := rec.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body, &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body["model"] != "dcim.device" {
		t.Errorf("body[model] = %v", body["model"])
	}
	if body["format"] != "jsonl" {
		t.Errorf("body[format] = %v, want jsonl", body["format"])
	}
	if body["include_custom_fields"] != true {
		t.Errorf("body[include_custom_fields] = %v, want true", body["include_custom_fields"])
	}
	if body["include_tags"] != true {
		t.Errorf("body[include_tags] = %v, want true", body["include_tags"])
	}
}

func TestExportHandles304NotModified(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotModified)
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.Export(context.Background(), "dcim.device", WithClientCacheKey("abc"))
	if err != nil {
		t.Fatalf("304 became an error: %v", err)
	}
	if got.StatusCode != http.StatusNotModified {
		t.Errorf("StatusCode = %d, want 304", got.StatusCode)
	}
	if !got.Cached {
		t.Error("Cached = false, want true for a 304")
	}
}

func TestExportCacheHitDownloadsFile(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/cache/") {
			_, _ = w.Write([]byte("cached rows"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"cached":true,"cache_key":"k1","row_count":7,
			"download_url":"/api/plugins/turbobulk/cache/k1/download/"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "export.jsonl.gz")
	got, err := c.Export(context.Background(), "dcim.device", WithOutputPath(out))
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if !got.Cached || got.RowCount != 7 {
		t.Errorf("Cached=%v RowCount=%d", got.Cached, got.RowCount)
	}
	if got.Path != out {
		t.Errorf("Path = %q, want %q", got.Path, out)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read downloaded file: %v", err)
	}
	if string(data) != "cached rows" {
		t.Errorf("downloaded content = %q", data)
	}
}

func TestExportCacheMissPollsThenDownloads(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/download/"):
			_, _ = w.Write([]byte("fresh rows"))
		case strings.Contains(r.URL.Path, "/jobs/"):
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"completed","data":{"rows_affected":5}}`))
		default:
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"pending","cached":false}`))
		}
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "export.jsonl.gz")
	got, err := c.Export(context.Background(), "dcim.device",
		WithOutputPath(out), WithPollInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if got.Cached {
		t.Error("Cached = true, want false on a cache miss")
	}
	data, _ := os.ReadFile(out)
	if string(data) != "fresh rows" {
		t.Errorf("downloaded content = %q", data)
	}
}

func TestExportDownloadURLPrecedence(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		jobBody  string
		wantPath string
	}{
		{
			"topLevelDownloadURL",
			`{"job_id":"j1","status":"completed","download_url":"/top/level/","data":{"file_url":"/data/level/"}}`,
			"/top/level/",
		},
		{
			"dataFileURL",
			`{"job_id":"j1","status":"completed","data":{"file_url":"/data/level/"}}`,
			"/data/level/",
		},
		{
			"constructedFallback",
			`{"job_id":"j1","status":"completed","data":{}}`,
			"/api/plugins/turbobulk/jobs/j1/download/",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var downloadPath string
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.Contains(r.URL.Path, "/jobs/") && !strings.HasSuffix(r.URL.Path, "/download/"):
					_, _ = w.Write([]byte(tc.jobBody))
				case r.URL.Path == "/api/plugins/turbobulk/export/":
					w.WriteHeader(http.StatusAccepted)
					_, _ = w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
				default:
					downloadPath = r.URL.Path
					_, _ = w.Write([]byte("x"))
				}
			})
			c := mustClient(t, srv.URL, "nbt_k.v")

			out := filepath.Join(t.TempDir(), "e.jsonl.gz")
			if _, err := c.Export(context.Background(), "dcim.device",
				WithOutputPath(out), WithPollInterval(time.Millisecond)); err != nil {
				t.Fatalf("Export: %v", err)
			}
			if downloadPath != tc.wantPath {
				t.Errorf("downloaded from %q, want %q", downloadPath, tc.wantPath)
			}
		})
	}
}

func TestExportNon2xxIsHTTPError(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"detail":"boom"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.Export(context.Background(), "dcim.device")
	if err == nil {
		t.Fatal("Export succeeded on a 500, want an error")
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != 500 {
		t.Errorf("error = %v, want *HTTPError with 500", err)
	}
}

func TestExportWithNoWaitReturnsSubmitResponseWithoutDownloading(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"job_id":"j1","status":"pending","cached":false}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.Export(context.Background(), "dcim.device", WithNoWait())
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if got.JobID != "j1" {
		t.Errorf("JobID = %q, want j1", got.JobID)
	}
	if got.Path != "" {
		t.Errorf("Path = %q, want empty — WithNoWait must not download", got.Path)
	}
	if n := len(srv.Requests()); n != 1 {
		t.Errorf("made %d requests, want 1 (no poll, no download)", n)
	}
}

// TestPresignedFailureIsNotAnAuthError covers the misdiagnosis this fix
// addresses. The presigned request is sent with no Authorization header on
// purpose, so a 401 or 403 from cloud storage is about the URL — expired,
// clock-skewed, a signature the provider rejected — and not about the NetBox
// token. Reporting it as *AuthError told the caller to check a credential that
// was never sent, and pointed them at the token-format documentation for a
// problem fixed by re-exporting.
//
// A legacy-format token is configured deliberately: that is the case that used to
// attach the "nbt_" hint, so it is the case that would regress most visibly.
// TestExportBodyWireForm pins the exact JSON the export endpoint receives.
//
// This is the test that makes replacing the map[string]any with a typed struct
// safe. The map encoded presence naturally — a key was there only if an option
// set it — whereas a struct needs omitempty, which conflates "unset" with "zero".
// That is fine for every field whose server default is false or absent, and a trap
// for include_custom_fields and include_tags, whose server default is true: if
// those carried omitempty, WithIncludeTags(false) would omit the key and the
// server would apply its default of true, silently doing the opposite of what was
// asked. Comparing whole payloads is what catches an omitempty added to the wrong
// field later.
func TestExportBodyWireForm(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		opts []ExportOption
		want string
	}{
		{
			"defaults send only what Export sets",
			nil,
			`{"model":"dcim.device","include_custom_fields":true,"include_tags":true,"format":"jsonl"}`,
		},
		{
			// The case omitempty would break.
			"include flags set to false reach the wire as false",
			[]ExportOption{WithIncludeCustomFields(false), WithIncludeTags(false)},
			`{"model":"dcim.device","include_custom_fields":false,"include_tags":false,"format":"jsonl"}`,
		},
		{
			"every option, in field order",
			[]ExportOption{
				WithFilters(map[string]any{"site_id": 1}),
				WithFields("id", "name"),
				WithIncludeCustomFields(false),
				WithIncludeTags(false),
				WithFormat(FormatParquet),
				WithForceRefresh(),
				WithCheckCacheOnly(),
				WithClientCacheKey("ck1"),
				WithBranch("br1"),
			},
			`{"model":"dcim.device","filters":{"site_id":1},"fields":["id","name"],` +
				`"include_custom_fields":false,"include_tags":false,"format":"parquet",` +
				`"force_refresh":true,"check_cache_only":true,"client_cache_key":"ck1","branch":"br1"}`,
		},
		{
			// WithOutputPath is client-side only and must not appear.
			"output path never reaches the server",
			[]ExportOption{WithOutputPath("/tmp/out.jsonl.gz")},
			`{"model":"dcim.device","include_custom_fields":true,"include_tags":true,"format":"jsonl"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
			})
			c := mustClient(t, srv.URL, "nbt_k.v")

			if _, err := c.Export(context.Background(), "dcim.device",
				append(tc.opts, WithNoWait())...); err != nil {
				t.Fatalf("Export: %v", err)
			}
			if got := string(srv.Last(t).Body); got != tc.want {
				t.Errorf("request body =\n\t%s\nwant\n\t%s", got, tc.want)
			}
		})
	}
}

func TestPresignedFailureIsNotAnAuthError(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusForbidden, http.StatusUnauthorized} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			storage := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>` + "\n" +
					`<Error><Code>AccessDenied</Code>` + "\n" +
					`<Message>Request has expired</Message></Error>`))
			})
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, storage.URL+"/bucket/f.jsonl.gz?sig=abc", http.StatusFound)
			})
			c := mustClient(t, srv.URL, "legacy-format-token-value")

			_, err := c.downloadExportFile(context.Background(),
				c.apiPath("jobs", "123", "download"), filepath.Join(t.TempDir(), "o.gz"), FormatJSONL)
			if err == nil {
				t.Fatal("downloadExportFile succeeded against a failing storage host")
			}

			var authErr *AuthError
			if errors.As(err, &authErr) {
				t.Errorf("storage %d became *AuthError: %v", status, err)
			}
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) {
				t.Fatalf("error is %T, want *HTTPError: %v", err, err)
			}
			if httpErr.StatusCode != status {
				t.Errorf("StatusCode = %d, want %d", httpErr.StatusCode, status)
			}
			// The v2-token hint must not appear: it is advice about a credential
			// this request did not carry.
			for _, unwanted := range []string{"nbt_", "authentication failed", "v2 token"} {
				if strings.Contains(err.Error(), unwanted) {
					t.Errorf("error = %q, must not mention %q for a storage failure", err, unwanted)
				}
			}
			// The provider's own explanation is what the caller needs, and it
			// arrives on one line despite the XML being multi-line.
			if !strings.Contains(err.Error(), "Request has expired") {
				t.Errorf("error = %q, want the storage provider's message", err)
			}
			if strings.ContainsAny(err.Error(), "\n\r") {
				t.Errorf("error = %q, want one line", err)
			}
		})
	}
}

// TestNetBoxDownloadFailureIsStillAnAuthError is the other half: the fix must not
// have disarmed the auth diagnosis on the leg that does carry the token. A
// download that fails at NetBox, with no redirect involved, still reports
// *AuthError with the hint.
func TestNetBoxDownloadFailureIsStillAnAuthError(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"detail":"Invalid token"}`))
	})
	c := mustClient(t, srv.URL, "legacy-format-token-value")

	_, err := c.downloadExportFile(context.Background(),
		c.apiPath("jobs", "123", "download"), filepath.Join(t.TempDir(), "o.gz"), FormatJSONL)

	var authErr *AuthError
	if !errors.As(err, &authErr) {
		t.Fatalf("error is %T, want *AuthError: %v", err, err)
	}
	if !strings.Contains(err.Error(), "nbt_") {
		t.Errorf("error = %q, want the v2-token hint on a NetBox 403", err)
	}
}

func TestDownloadFollowsRedirectWithoutAuthHeader(t *testing.T) {
	t.Parallel()
	var presignedAuth string
	var presignedHit bool
	storage := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		presignedHit = true
		presignedAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte("real file data"))
	})

	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, storage.URL+"/bucket/file.jsonl.gz?sig=abc", http.StatusFound)
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	got, err := c.downloadExportFile(context.Background(),
		c.apiBase()+"/jobs/123/download/", out, "jsonl")
	if err != nil {
		t.Fatalf("downloadExportFile: %v", err)
	}

	if !presignedHit {
		t.Fatal("redirect was not followed")
	}
	if presignedAuth != "" {
		t.Errorf("presigned URL received Authorization=%q, want none", presignedAuth)
	}
	data, _ := os.ReadFile(got)
	if string(data) != "real file data" {
		t.Errorf("content = %q", data)
	}
}

// The three tests below cover the leg the first version of this fix missed. A
// redirect is not the only way a download reaches cloud storage: NetBox can put
// the presigned URL straight in download_url or data.file_url, and then there is
// no 3xx to notice. Deciding "is this NetBox or is this storage?" from how the
// URL was arrived at rather than from which host it names left that path sending
// the token to a third party and misreporting its 403s.
func TestDirectStorageDownloadSendsNoToken(t *testing.T) {
	t.Parallel()
	var gotAuth string
	var hit bool
	storage := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		hit = true
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte("real file data"))
	})
	c := mustClient(t, "http://netbox.example.invalid", "nbt_k.v")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	got, err := c.downloadExportFile(context.Background(),
		storage.URL+"/bucket/f.jsonl.gz?sig=abc", out, FormatJSONL)
	if err != nil {
		t.Fatalf("downloadExportFile: %v", err)
	}

	if !hit {
		t.Fatal("storage host was never contacted")
	}
	if gotAuth != "" {
		t.Errorf("storage host received Authorization=%q, want none", gotAuth)
	}
	data, _ := os.ReadFile(got)
	if string(data) != "real file data" {
		t.Errorf("content = %q, want the storage body", data)
	}
}

func TestDirectStorageFailureIsNotAnAuthError(t *testing.T) {
	t.Parallel()
	storage := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`<Error><Code>SignatureDoesNotMatch</Code>` +
			`<Message>Request has expired</Message></Error>`))
	})
	c := mustClient(t, "http://netbox.example.invalid", "legacy-format-token-value")

	_, err := c.downloadExportFile(context.Background(),
		storage.URL+"/bucket/f.jsonl.gz?sig=abc", filepath.Join(t.TempDir(), "o.gz"), FormatJSONL)
	if err == nil {
		t.Fatal("downloadExportFile succeeded against a failing storage host")
	}

	var authErr *AuthError
	if errors.As(err, &authErr) {
		t.Errorf("a direct storage 403 became *AuthError: %v", err)
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("error is %T, want *HTTPError: %v", err, err)
	}
	if httpErr.StatusCode != http.StatusForbidden {
		t.Errorf("StatusCode = %d, want 403", httpErr.StatusCode)
	}
	if strings.Contains(err.Error(), "nbt_") {
		t.Errorf("error = %q, must not advise about a token it never sent", err)
	}
}

// The end-to-end path, since the two tests above call downloadExportFile
// directly: a completed job whose data.file_url names a storage host must not
// leak the token when Export follows it.
func TestExportToAThirdPartyFileURLSendsNoToken(t *testing.T) {
	t.Parallel()
	var gotAuth string
	storage := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte("x"))
	})
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/plugins/turbobulk/export/" {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
			return
		}
		_, _ = w.Write([]byte(`{"job_id":"j1","status":"completed","data":{"file_url":"` +
			storage.URL + `/bucket/f.jsonl.gz?sig=abc"}}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "e.jsonl.gz")
	if _, err := c.Export(context.Background(), "dcim.device",
		WithOutputPath(out), WithPollInterval(time.Millisecond)); err != nil {
		t.Fatalf("Export: %v", err)
	}
	if gotAuth != "" {
		t.Errorf("storage host received Authorization=%q, want none", gotAuth)
	}
}

// A redirect that stays on the NetBox host is not a presigned URL, so it keeps
// the credential. The old code dropped the token for any redirect at all, which
// meant a NetBox-internal 3xx — a reverse proxy normalising a path, say — turned
// the follow-up request into an unauthenticated one and answered 403.
func TestSameHostRedirectKeepsTheToken(t *testing.T) {
	t.Parallel()
	var downloadAuth string
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/download/") {
			http.Redirect(w, r, "/internal/file.jsonl.gz", http.StatusFound)
			return
		}
		downloadAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte("x"))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	if _, err := c.downloadExportFile(context.Background(),
		c.apiPath("jobs", "123", "download"),
		filepath.Join(t.TempDir(), "d.gz"), FormatJSONL); err != nil {
		t.Fatalf("downloadExportFile: %v", err)
	}
	if downloadAuth == "" {
		t.Error("same-host redirect target received no Authorization header, want the token")
	}
}

// The guard against over-correcting: an absolute URL naming the NetBox host is
// still the authenticated leg, even though it arrived the same way a storage URL
// would. TestNetBoxDownloadFailureIsStillAnAuthError covers the relative form.
func TestAbsoluteNetBoxDownloadURLStillCarriesTheToken(t *testing.T) {
	t.Parallel()
	var gotAuth string
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte("x"))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	if _, err := c.downloadExportFile(context.Background(),
		srv.URL+"/api/plugins/turbobulk/jobs/123/download/",
		filepath.Join(t.TempDir(), "d.gz"), FormatJSONL); err != nil {
		t.Fatalf("downloadExportFile: %v", err)
	}
	if gotAuth == "" {
		t.Error("NetBox host received no Authorization header, want the token")
	}
}

// isNetBoxHost is the whole of the credential decision, so its edges are pinned
// directly rather than only through a server. Every "false" row is a row where
// the token is withheld: that is the safe direction, because an omitted token
// produces a readable 403 while a leaked one cannot be recalled.
func TestIsNetBoxHostDecidesTheCredential(t *testing.T) {
	t.Parallel()
	const base = "https://netbox.example.com:8443"
	cases := []struct {
		name string
		url  string
		want bool
	}{
		{"same host and port", base + "/api/plugins/turbobulk/jobs/1/download/", true},
		{"host case differs", "https://NetBox.Example.COM:8443/x", true},
		{"scheme differs but host does not", "http://netbox.example.com:8443/x", true},
		{"different host", "https://s3.amazonaws.com/bucket/f.gz?sig=abc", false},
		{"different port is a different origin", "https://netbox.example.com:9999/x", false},
		{"subdomain is not the host", "https://evil.netbox.example.com/x", false},
		{"host is a suffix of the base host", "https://example.com:8443/x", false},
		{"no host at all", "jobs/1/download/", false},
		{"unparseable", "https://netbox.example.com:8443/\x7f", false},
		{"empty", "", false},
	}
	c := mustClient(t, base, "nbt_k.v")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := c.isNetBoxHost(tc.url); got != tc.want {
				t.Errorf("isNetBoxHost(%q) = %v, want %v", tc.url, got, tc.want)
			}
		})
	}
}

// New accepts any non-empty BaseURL without checking that it parses, so a
// misconfigured client can have no host of its own. Two empty hosts must not
// compare equal and hand the token to whatever the URL turns out to name.
func TestHostlessBaseURLNeverMatches(t *testing.T) {
	t.Parallel()
	c := mustClient(t, "not-a-url", "nbt_k.v")
	for _, rawURL := range []string{"jobs/1/download/", "", "not-a-url/x"} {
		if c.isNetBoxHost(rawURL) {
			t.Errorf("isNetBoxHost(%q) = true for a hostless BaseURL, want false", rawURL)
		}
	}
}

// The other half of the same fail-safe: if the configured BaseURL itself will not
// parse, there is no host to compare against, so nothing may be treated as NetBox.
func TestUnparseableBaseURLNeverMatches(t *testing.T) {
	t.Parallel()
	c := mustClient(t, "http://\x7f.example.com", "nbt_k.v")
	for _, rawURL := range []string{
		"https://s3.example.com/bucket/f.gz",
		"http://\x7f.example.com/api/plugins/turbobulk/jobs/1/download/",
	} {
		if c.isNetBoxHost(rawURL) {
			t.Errorf("isNetBoxHost(%q) = true for an unparseable BaseURL, want false", rawURL)
		}
	}
}

// A storage host that cannot be reached is a transport failure, and must be
// labelled as the storage leg rather than as a NetBox request.
func TestUnreachableStorageHostIsAConnectionError(t *testing.T) {
	t.Parallel()
	// A listener opened and immediately closed yields an address nothing serves.
	dead := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {})
	deadURL := dead.URL
	dead.Close()

	c := mustClient(t, "http://netbox.example.invalid", "nbt_k.v")
	_, err := c.downloadExportFile(context.Background(),
		deadURL+"/bucket/f.gz?sig=abc", filepath.Join(t.TempDir(), "o.gz"), FormatJSONL)

	var connErr *ConnectionError
	if !errors.As(err, &connErr) {
		t.Fatalf("error is %T, want *ConnectionError: %v", err, err)
	}
	if !strings.Contains(connErr.Op, "presigned") {
		t.Errorf("Op = %q, want it to name the presigned leg", connErr.Op)
	}
	var authErr *AuthError
	if errors.As(err, &authErr) {
		t.Errorf("unreachable storage became *AuthError: %v", err)
	}
}

func TestResolveLocation(t *testing.T) {
	t.Parallel()
	const req = "https://netbox.example.com/api/plugins/turbobulk/jobs/1/download/"
	cases := []struct{ name, location, want string }{
		{
			"absolute location is used as given",
			"https://s3.example.com/b/f.gz?sig=abc", "https://s3.example.com/b/f.gz?sig=abc",
		},
		{
			"root-relative resolves against the request host",
			"/internal/f.gz", "https://netbox.example.com/internal/f.gz",
		},
		// The request path ends in a slash, so RFC 3986 §5.3 merges into that
		// directory rather than replacing the last segment.
		{
			"path-relative resolves inside the request directory",
			"f.gz", "https://netbox.example.com/api/plugins/turbobulk/jobs/1/download/f.gz",
		},
		{
			"protocol-relative keeps the scheme",
			"//s3.example.com/b/f.gz", "https://s3.example.com/b/f.gz",
		},
		{
			"an unparseable location is returned unchanged, to fail at the request",
			"https://\x7f/f.gz", "https://\x7f/f.gz",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveLocation(req, tc.location); got != tc.want {
				t.Errorf("resolveLocation(_, %q) = %q, want %q", tc.location, got, tc.want)
			}
		})
	}
}

func TestDownloadDirect200WritesFile(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("local file bytes"))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	got, err := c.downloadExportFile(context.Background(), srv.URL+"/f", out, "jsonl")
	if err != nil {
		t.Fatalf("downloadExportFile: %v", err)
	}
	data, _ := os.ReadFile(got)
	if string(data) != "local file bytes" {
		t.Errorf("content = %q", data)
	}
}

func TestDownloadRelativeURLPrependsBaseURL(t *testing.T) {
	t.Parallel()
	var gotPath string
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_, _ = w.Write([]byte("data"))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	if _, err := c.downloadExportFile(context.Background(),
		"/api/plugins/turbobulk/jobs/123/download/", out, "jsonl"); err != nil {
		t.Fatalf("downloadExportFile: %v", err)
	}
	if gotPath != "/api/plugins/turbobulk/jobs/123/download/" {
		t.Errorf("path = %q; the relative URL was not resolved against BaseURL", gotPath)
	}
}

func TestDownloadErrorPropagates(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"detail":"no such job"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	_, err := c.downloadExportFile(context.Background(), srv.URL+"/missing", out, "jsonl")
	if err == nil {
		t.Fatal("downloadExportFile succeeded on a 404")
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != 404 {
		t.Errorf("error = %v, want *HTTPError with 404", err)
	}
}

func TestDownloadTempFileSuffixByFormat(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("x"))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	for format, suffix := range map[Format]string{FormatJSONL: ".jsonl.gz", FormatParquet: ".parquet"} {
		got, err := c.downloadExportFile(context.Background(), srv.URL+"/f", "", format)
		if err != nil {
			t.Fatalf("downloadExportFile(%s): %v", format, err)
		}
		defer func() { _ = os.Remove(got) }()
		if !strings.HasSuffix(got, suffix) {
			t.Errorf("format %s produced %q, want suffix %q", format, got, suffix)
		}
	}
}

func TestCheckExportCacheDoesNotDownload(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"cached":true,"cache_key":"k1","download_url":"/should/not/be/fetched/"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.CheckExportCache(context.Background(), "dcim.device")
	if err != nil {
		t.Fatalf("CheckExportCache: %v", err)
	}
	if got.Path != "" {
		t.Errorf("Path = %q, want empty — CheckExportCache must not download", got.Path)
	}
	if n := len(srv.Requests()); n != 1 {
		t.Errorf("made %d requests, want 1", n)
	}

	var body map[string]any
	if err := json.Unmarshal(srv.Last(t).Body, &body); err != nil {
		t.Fatalf("decoding request body: %v", err)
	}
	if body["check_cache_only"] != true {
		t.Errorf("body[check_cache_only] = %v, want true", body["check_cache_only"])
	}
}

// TestDownloadPresignedRejectionIsNotAnAuthError checks that a storage
// provider's 403 on the presigned URL is not diagnosed as a NetBox token
// problem. The NetBox token never reaches that URL, so no token change can fix
// it, and the provider's own error code must survive for the caller to read.
func TestDownloadPresignedRejectionIsNotAnAuthError(t *testing.T) {
	const s3Body = `<?xml version="1.0" encoding="UTF-8"?>` +
		`<Error><Code>SignatureDoesNotMatch</Code><Message>Request has expired</Message></Error>`
	storage := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(s3Body))
	})
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, storage.URL+"/bucket/file.jsonl.gz?sig=abc", http.StatusFound)
	})
	// A legacy (non-nbt_) token is the case that used to attach the v2 hint.
	c := mustClient(t, srv.URL, "0123456789abcdef0123456789abcdef01234567")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	_, err := c.downloadExportFile(context.Background(),
		c.apiBase()+"/jobs/123/download/", out, "jsonl")

	var authErr *AuthError
	if errors.As(err, &authErr) {
		t.Fatalf("presigned 403 became an *AuthError: %v", err)
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("error is %T, want *HTTPError: %v", err, err)
	}
	if httpErr.StatusCode != http.StatusForbidden {
		t.Errorf("StatusCode = %d, want 403", httpErr.StatusCode)
	}
	if !strings.Contains(string(httpErr.Body), "SignatureDoesNotMatch") {
		t.Errorf("Body = %q, want the provider's error code", httpErr.Body)
	}
	if strings.Contains(err.Error(), "nbt_") {
		t.Errorf("error = %q, should not carry the NetBox token hint", err)
	}
}

// TestDownloadNetBox403IsStillAnAuthError guards the other side: a 403 from
// NetBox itself, before any redirect, is still a token problem.
func TestDownloadNetBox403IsStillAnAuthError(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"detail":"Invalid token"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	out := filepath.Join(t.TempDir(), "d.jsonl.gz")
	_, err := c.downloadExportFile(context.Background(),
		c.apiBase()+"/jobs/123/download/", out, "jsonl")
	var authErr *AuthError
	if !errors.As(err, &authErr) {
		t.Fatalf("error is %T, want *AuthError: %v", err, err)
	}
}
