package turbobulk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go/internal/testutil"
)

func TestNewWithExplicitArgs(t *testing.T) {
	t.Parallel()
	c, err := New(WithBaseURL("http://netbox:8080"), WithToken("test-token"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.BaseURL != "http://netbox:8080" {
		t.Errorf("BaseURL = %q", c.BaseURL)
	}
	if c.Token != "test-token" {
		t.Errorf("Token = %q", c.Token)
	}
}

func TestNewStripsTrailingSlash(t *testing.T) {
	t.Parallel()
	c, err := New(WithBaseURL("http://netbox:8080/"), WithToken("test-token"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.BaseURL != "http://netbox:8080" {
		t.Errorf("BaseURL = %q, want no trailing slash", c.BaseURL)
	}
}

func TestNewFromEnvVars(t *testing.T) {
	t.Setenv("NETBOX_URL", "http://env-netbox:8080")
	t.Setenv("NETBOX_TOKEN", "env-token")

	c, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.BaseURL != "http://env-netbox:8080" {
		t.Errorf("BaseURL = %q", c.BaseURL)
	}
	if c.Token != "env-token" {
		t.Errorf("Token = %q", c.Token)
	}
}

func TestNewExplicitArgsBeatEnvVars(t *testing.T) {
	t.Setenv("NETBOX_URL", "http://env-netbox:8080")
	t.Setenv("NETBOX_TOKEN", "env-token")

	c, err := New(WithBaseURL("http://explicit:9090"), WithToken("explicit-token"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.BaseURL != "http://explicit:9090" {
		t.Errorf("BaseURL = %q, want the explicit value", c.BaseURL)
	}
}

func TestNewMissingURLFails(t *testing.T) {
	t.Setenv("NETBOX_URL", "")
	t.Setenv("NETBOX_TOKEN", "")

	_, err := New(WithToken("test-token"))
	if err == nil {
		t.Fatal("New succeeded with no URL, want error")
	}
	if !errors.Is(err, ErrTurboBulk) {
		t.Errorf("error does not unwrap to ErrTurboBulk: %v", err)
	}
	if !strings.Contains(err.Error(), "URL required") {
		t.Errorf("error = %q, want it to mention \"URL required\"", err)
	}
}

func TestNewMissingTokenFails(t *testing.T) {
	t.Setenv("NETBOX_URL", "")
	t.Setenv("NETBOX_TOKEN", "")

	_, err := New(WithBaseURL("http://netbox:8080"))
	if err == nil {
		t.Fatal("New succeeded with no token, want error")
	}
	if !strings.Contains(err.Error(), "token required") {
		t.Errorf("error = %q, want it to mention \"token required\"", err)
	}
}

func TestNewDefaultClientBoundsResponseHeaderWait(t *testing.T) {
	for _, insecure := range []bool{false, true} {
		opts := []ClientOption{WithBaseURL("http://netbox:8080"), WithToken("t")}
		if insecure {
			opts = append(opts, WithInsecureSkipVerify())
		}
		c, err := New(opts...)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		tr, ok := c.httpClient.Transport.(*http.Transport)
		if !ok {
			t.Fatalf("insecure=%v: Transport is %T, want *http.Transport", insecure, c.httpClient.Transport)
		}
		if tr.ResponseHeaderTimeout != defaultResponseHeaderTimeout {
			t.Errorf("insecure=%v: ResponseHeaderTimeout = %v, want %v",
				insecure, tr.ResponseHeaderTimeout, defaultResponseHeaderTimeout)
		}
		if c.httpClient.Timeout != 0 {
			t.Errorf("insecure=%v: Timeout = %v, want 0 so long downloads and uploads are not cut off",
				insecure, c.httpClient.Timeout)
		}
	}
}

func TestNewLeavesSuppliedClientTimeoutsAlone(t *testing.T) {
	custom := &http.Client{Transport: &http.Transport{}}
	c, err := New(WithBaseURL("http://netbox:8080"), WithToken("t"), WithHTTPClient(custom))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if tr := c.httpClient.Transport.(*http.Transport); tr.ResponseHeaderTimeout != 0 {
		t.Errorf("ResponseHeaderTimeout = %v, want the supplied transport's 0", tr.ResponseHeaderTimeout)
	}
}

// roundTripperFunc adapts a function to http.RoundTripper, standing in for a
// wrapping transport such as otelhttp's.
type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// okResponse is a minimal 200 response with an empty JSON array body.
func okResponse(r *http.Request) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(`[]`)),
		Request:    r,
	}
}

// TestNewSurvivesReplacedDefaultTransport checks that New works when the
// program has replaced http.DefaultTransport, as httpmock.Activate does, and
// that requests still go through the replacement.
func TestNewSurvivesReplacedDefaultTransport(t *testing.T) {
	orig := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = orig })
	var calls atomic.Int32
	http.DefaultTransport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return okResponse(r), nil
	})

	c := mustClient(t, "http://netbox:8080", "t")
	if err := probe(t, c); err != nil {
		t.Fatalf("probe: %v", err)
	}
	if calls.Load() != 1 {
		t.Errorf("replacement transport saw %d requests, want 1", calls.Load())
	}
}

func TestSuppliedClientTransportIsUsed(t *testing.T) {
	var calls atomic.Int32
	custom := &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return okResponse(r), nil
	})}
	c, err := New(WithBaseURL("http://netbox:8080"), WithToken("t"), WithHTTPClient(custom))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := probe(t, c); err != nil {
		t.Fatalf("probe: %v", err)
	}
	if calls.Load() != 1 {
		t.Errorf("supplied transport saw %d requests, want 1", calls.Load())
	}
}

// TestInsecureSkipVerifyRejectsWrappedTransport checks that New refuses to
// disable TLS verification on a transport it cannot configure, rather than
// silently replacing it and losing whatever the wrapper did.
func TestInsecureSkipVerifyRejectsWrappedTransport(t *testing.T) {
	wrapped := &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		return okResponse(r), nil
	})}
	_, err := New(WithBaseURL("http://netbox:8080"), WithToken("t"),
		WithHTTPClient(wrapped), WithInsecureSkipVerify())
	var valErr *ValidationError
	if !errors.As(err, &valErr) {
		t.Fatalf("error is %T, want *ValidationError: %v", err, err)
	}
	if !strings.Contains(err.Error(), "WithInsecureSkipVerify") {
		t.Errorf("error = %q, want it to name WithInsecureSkipVerify", err)
	}
}

// TestInsecureSkipVerifyAcceptsSelfSignedCert checks that TLS verification is
// really off, not just that the option was recorded.
func TestInsecureSkipVerifyAcceptsSelfSignedCert(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)

	strict := mustClient(t, srv.URL, "t")
	if err := probe(t, strict); err == nil {
		t.Error("probe without WithInsecureSkipVerify succeeded against a self-signed certificate")
	}

	insecure, err := New(WithBaseURL(srv.URL), WithToken("t"), WithInsecureSkipVerify())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := probe(t, insecure); err != nil {
		t.Errorf("probe with WithInsecureSkipVerify: %v", err)
	}
}

// probe issues a GET through the client so transport behavior and error
// mapping can be tested before any public API method exists.
func probe(t *testing.T, c *Client) error {
	t.Helper()
	var out any
	return c.get(context.Background(), c.apiBase()+"/models/", nil, &out)
}

func TestAuthHeaderForV2Token(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[]`))
	})
	c := mustClient(t, srv.URL, "nbt_key123.plaintextvalue")

	if err := probe(t, c); err != nil {
		t.Fatalf("probe: %v", err)
	}
	got := srv.Last(t).Header.Get("Authorization")
	if got != "Bearer nbt_key123.plaintextvalue" {
		t.Errorf("Authorization = %q, want Bearer for a v2 token", got)
	}
}

func TestAuthHeaderForV1Token(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[]`))
	})
	c := mustClient(t, srv.URL, "0123456789abcdef0123456789abcdef01234567")

	if err := probe(t, c); err != nil {
		t.Fatalf("probe: %v", err)
	}
	got := srv.Last(t).Header.Get("Authorization")
	if got != "Token 0123456789abcdef0123456789abcdef01234567" {
		t.Errorf("Authorization = %q, want Token for a legacy token", got)
	}
}

func TestAuthError403WithNonNBTTokenIncludesHint(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"detail":"Invalid v1 token"}`))
	})
	c := mustClient(t, srv.URL, "plaintext-only-token-value-40chars0000")

	err := probe(t, c)
	var authErr *AuthError
	if !errors.As(err, &authErr) {
		t.Fatalf("error is %T, want *AuthError: %v", err, err)
	}
	msg := err.Error()
	for _, want := range []string{"nbt_", "v2 token"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error = %q, missing %q", msg, want)
		}
	}
}

func TestAuthError403WithNBTTokenHasNoHint(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"detail":"Invalid v2 token"}`))
	})
	c := mustClient(t, srv.URL, "nbt_key123456ab.plaintextvalue")

	err := probe(t, c)
	var authErr *AuthError
	if !errors.As(err, &authErr) {
		t.Fatalf("error is %T, want *AuthError", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "Invalid v2 token") {
		t.Errorf("error = %q, want the server detail", msg)
	}
	if strings.Contains(msg, "does not start with") {
		t.Errorf("error = %q, should not carry the v2 hint for an nbt_ token", msg)
	}
}

func TestAuthError401WithNonNBTTokenIncludesHint(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"detail":"Invalid v1 token"}`))
	})
	c := mustClient(t, srv.URL, "some-legacy-token")

	err := probe(t, c)
	if !strings.Contains(err.Error(), "nbt_") {
		t.Errorf("error = %q, missing the v2 hint", err)
	}
}

func TestWritesDisabledIsNotAnAuthError(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"detail":"TurboBulk write operations are disabled. Set 'enable_writes' to True in PLUGINS_CONFIG to enable."}`))
	})
	c := mustClient(t, srv.URL, "nbt_key123456ab.plaintextvalue")

	err := probe(t, c)
	var authErr *AuthError
	if errors.As(err, &authErr) {
		t.Fatal("writes-disabled 403 became an *AuthError; it must stay a plain *HTTPError")
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("error is %T, want *HTTPError", err)
	}
	msg := err.Error()
	for _, want := range []string{"write operations are disabled", "enable_writes"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error = %q, missing %q", msg, want)
		}
	}
}

func TestNonAuthErrorIsHTTPError(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"boom"}`))
	})
	c := mustClient(t, srv.URL, "test-token")

	err := probe(t, c)
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("error is %T, want *HTTPError", err)
	}
	if httpErr.StatusCode != 500 {
		t.Errorf("StatusCode = %d, want 500", httpErr.StatusCode)
	}
}

// TestClientStringRedactsToken is the assertion that matters: the token must not
// appear in output, whichever verb a caller reaches for. Before String existed,
// %+v on a Client printed the credential verbatim, so any program that logged its
// client — or logged a struct with a client in it — wrote a usable NetBox token
// to disk.
func TestClientStringRedactsToken(t *testing.T) {
	t.Parallel()
	const secret = "nbt_keyid.plaintextsecretvalue"
	c := &Client{BaseURL: "https://nb.example.com", Token: secret}

	// Every form a client plausibly reaches a log through. The %s row goes
	// through the verb on purpose — that it routes to String is the thing under
	// test, so calling String directly instead would test nothing. The row below
	// already covers the direct call.
	outputs := map[string]string{
		"%v":  fmt.Sprintf("%v", c),
		"%+v": fmt.Sprintf("%+v", c),
		//lint:ignore S1025 the %s verb is the subject of this assertion, not a detour around String
		"%s":         fmt.Sprintf("%s", c), //nolint:staticcheck // S1025: see the lint:ignore above; golangci-lint does not read that form
		"fmt.Sprint": fmt.Sprint(c),
		"String":     c.String(),
		"nested in struct": fmt.Sprintf("%+v", struct {
			Name   string
			Client *Client
		}{"job", c}),
		"in a slice": fmt.Sprintf("%v", []*Client{c}),
		"in a map":   fmt.Sprintf("%v", map[string]*Client{"c": c}),
	}

	for verb, got := range outputs {
		if strings.Contains(got, secret) {
			t.Errorf("%s leaked the token: %s", verb, got)
		}
		if strings.Contains(got, "plaintextsecretvalue") {
			t.Errorf("%s leaked the token's secret part: %s", verb, got)
		}
		// The base URL is not secret and is the useful half.
		if !strings.Contains(got, "nb.example.com") {
			t.Errorf("%s does not report the base URL: %s", verb, got)
		}
	}
}

// TestClientStringReportsTokenShape pins the diagnostic value: a redacted token
// still has to say enough to debug an auth failure, since a legacy-format token
// against NetBox 4.5+ is the single most common cause and AuthError's hint exists
// for exactly that.
func TestClientStringReportsTokenShape(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		token string
		want  string
	}{
		{"v2", "nbt_key.secret", `redacted (v2, "nbt_" prefix)`},
		{"legacy", "0123456789abcdef", "redacted (legacy format)"},
		{"unset", "", "unset"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := (&Client{BaseURL: "https://nb", Token: tc.token}).String()
			if !strings.Contains(got, tc.want) {
				t.Errorf("String() = %q, want it to contain %q", got, tc.want)
			}
		})
	}
}

// TestClientStringHandlesNil keeps a nil client from panicking inside fmt, which
// would turn a stray log line into a %!v(PANIC=...) in someone's output.
func TestClientStringHandlesNil(t *testing.T) {
	t.Parallel()
	var c *Client
	if got := c.String(); got != "<nil>" {
		t.Errorf("String() = %q, want %q", got, "<nil>")
	}
	if got := fmt.Sprintf("%v", c); strings.Contains(got, "PANIC") {
		t.Errorf("%%v on a nil Client panicked: %s", got)
	}
}

// TestGoStringStillExposesFields documents the acknowledged limit rather than
// leaving it to be discovered: %#v formats struct fields directly and ignores
// Stringer, so it remains a debugging escape hatch — the same position url.URL
// takes. Asserted so that if a future change adds GoString, this test fails and
// the doc comment gets corrected with it.
func TestGoStringStillExposesFields(t *testing.T) {
	t.Parallel()
	const secret = "nbt_keyid.plaintextsecretvalue"
	c := &Client{BaseURL: "https://nb", Token: secret}

	if got := fmt.Sprintf("%#v", c); !strings.Contains(got, secret) {
		t.Errorf("%%#v = %s; it no longer exposes Token, so Client's doc comment "+
			"describing %%#v as an escape hatch needs updating", got)
	}
}

// TestClientIsSafeForConcurrentUse backs the claim in Client's doc comment,
// which previously had nothing behind it. Under -race, which CI runs, this fails
// if any call path mutates shared client state.
//
// It deliberately does not write to BaseURL or Token: the doc comment's condition
// is that they are not modified after New, so a test that mutated them would be
// asserting the opposite of the contract. What is exercised is the supported
// case — one client, many goroutines, mixed read and write operations.
func TestClientIsSafeForConcurrentUse(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/jobs/"):
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"completed","data":{"rows_affected":1}}`))
		case strings.Contains(r.URL.Path, "/models/"):
			_, _ = w.Write([]byte(`[{"app_label":"dcim","model_name":"site"}]`))
		default:
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
		}
	})
	c := mustClient(t, srv.URL, "nbt_k.v")
	dataPath := writeTempData(t, "rows.jsonl", "{}\n")

	// A per-call progress callback writes to r.progress on a shared request-free
	// path; if any of that state were held on the Client, -race would catch it.
	const goroutines = 8
	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := context.Background()
			var err error
			switch i % 4 {
			case 0:
				_, err = c.Models(ctx)
			case 1:
				_, err = c.JobStatus(ctx, "j1")
			case 2:
				_, err = c.Load(ctx, "dcim.site", dataPath, WithPollInterval(time.Millisecond))
			case 3:
				_, err = c.WaitForJob(ctx, "j1",
					WithPollInterval(time.Millisecond),
					WithProgress(func(Progress) {}),
				)
			}
			if err != nil {
				t.Errorf("goroutine %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
}

func TestAPIPathEscapesSegments(t *testing.T) {
	t.Parallel()
	c := &Client{BaseURL: "https://nb.example.com"}

	cases := []struct {
		name     string
		segments []string
		want     string
	}{
		{"no segments", nil, "https://nb.example.com/api/plugins/turbobulk/"},
		{"literal", []string{"models"}, "https://nb.example.com/api/plugins/turbobulk/models/"},
		{
			"ordinary values pass through unchanged",
			[]string{"jobs", "abc-123"},
			"https://nb.example.com/api/plugins/turbobulk/jobs/abc-123/",
		},
		{
			"a dotted model name needs no escaping",
			[]string{"models", "dcim.device"},
			"https://nb.example.com/api/plugins/turbobulk/models/dcim.device/",
		},
		{
			"trailing segment after a value",
			[]string{"jobs", "abc-123", "download"},
			"https://nb.example.com/api/plugins/turbobulk/jobs/abc-123/download/",
		},

		// The cases that motivate the escaping. Each of these used to change
		// the request target.
		{
			"path traversal is neutralized",
			[]string{"jobs", "../../../api/dcim/sites"},
			"https://nb.example.com/api/plugins/turbobulk/jobs/..%2F..%2F..%2Fapi%2Fdcim%2Fsites/",
		},
		{
			"a query string cannot be injected",
			[]string{"models", "dcim.site?x=1"},
			"https://nb.example.com/api/plugins/turbobulk/models/dcim.site%3Fx=1/",
		},
		{
			"a fragment cannot be injected",
			[]string{"jobs", "abc#frag"},
			"https://nb.example.com/api/plugins/turbobulk/jobs/abc%23frag/",
		},
		{
			"an embedded slash cannot add a segment",
			[]string{"models", "dcim/device"},
			"https://nb.example.com/api/plugins/turbobulk/models/dcim%2Fdevice/",
		},
		{
			"an already-escaped value is not decoded",
			[]string{"jobs", "..%2f.."},
			"https://nb.example.com/api/plugins/turbobulk/jobs/..%252f../",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := c.apiPath(tc.segments...); got != tc.want {
				t.Errorf("apiPath(%q) = %q, want %q", tc.segments, got, tc.want)
			}
		})
	}
}

// TestPathSegmentsEscapedOnTheWire is the end-to-end form: the escaping has to
// survive into the actual request target, not just apiPath's return value.
//
// The assertions are on EscapedPath, not Path. Path is decoded, so a correctly
// escaped "%2F" reappears there as "/" and looks exactly like the unescaped
// value that used to rewrite the target.
func TestPathSegmentsEscapedOnTheWire(t *testing.T) {
	t.Parallel()
	const traversal = "../../../api/dcim/sites"

	t.Run("JobStatus", func(t *testing.T) {
		srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"job_id":"x","status":"completed"}`))
		})
		c := mustClient(t, srv.URL, "nbt_k.v")

		if _, err := c.JobStatus(context.Background(), traversal); err != nil {
			t.Fatalf("JobStatus: %v", err)
		}
		got := srv.Last(t)
		want := "/api/plugins/turbobulk/jobs/..%2F..%2F..%2Fapi%2Fdcim%2Fsites/"
		if got.EscapedPath != want {
			t.Errorf("EscapedPath = %q, want %q", got.EscapedPath, want)
		}
		if !strings.HasPrefix(got.EscapedPath, "/api/plugins/turbobulk/jobs/") {
			t.Errorf("request escaped the plugin's job namespace: %q", got.EscapedPath)
		}
	})

	t.Run("ModelSchema", func(t *testing.T) {
		srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"app_label":"dcim","model_name":"site"}`))
		})
		c := mustClient(t, srv.URL, "nbt_k.v")

		if _, err := c.ModelSchema(context.Background(), "dcim.site?x=1"); err != nil {
			t.Fatalf("ModelSchema: %v", err)
		}
		got := srv.Last(t)
		want := "/api/plugins/turbobulk/models/dcim.site%3Fx=1/"
		if got.EscapedPath != want {
			t.Errorf("EscapedPath = %q, want %q", got.EscapedPath, want)
		}
		if got.Query != "" {
			t.Errorf("Query = %q, want empty — the value must not become a query string", got.Query)
		}
	})
}

func mustClient(t *testing.T, baseURL, token string) *Client {
	t.Helper()
	c, err := New(WithBaseURL(baseURL), WithToken(token))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}
