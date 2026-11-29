package turbobulk

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// newTestClient builds a client against an httptest server with retries off
// unless opts say otherwise.
func newTestClient(t *testing.T, handler http.Handler, opts ...Option) (*Client, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	base := []Option{WithBaseURL(server.URL), WithToken("nbt_test.token"), WithoutRetry()}
	client, err := New(append(base, opts...)...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return client, server
}

func TestNewRequiresURLAndToken(t *testing.T) {
	t.Setenv("NETBOX_URL", "")
	t.Setenv("NETBOX_TOKEN", "")
	if _, err := New(); err == nil || !strings.Contains(err.Error(), "NetBox URL required") {
		t.Fatalf("expected URL error, got %v", err)
	}
	if _, err := New(WithBaseURL("https://nb.example.com")); err == nil || !strings.Contains(err.Error(), "API token required") {
		t.Fatalf("expected token error, got %v", err)
	}
	if _, err := New(WithBaseURL("nb.example.com"), WithToken("x")); err == nil || !strings.Contains(err.Error(), "http://") {
		t.Fatalf("expected scheme error, got %v", err)
	}
}

func TestNewReadsEnvironmentAndStripsSlash(t *testing.T) {
	t.Setenv("NETBOX_URL", "https://nb.example.com/")
	t.Setenv("NETBOX_TOKEN", "nbt_abc.def")
	c, err := New()
	if err != nil {
		t.Fatal(err)
	}
	if c.BaseURL() != "https://nb.example.com" {
		t.Errorf("BaseURL = %q", c.BaseURL())
	}
	if c.APIBase() != "https://nb.example.com/api/plugins/turbobulk" {
		t.Errorf("APIBase = %q", c.APIBase())
	}
	if !errors.Is(&Error{Msg: "x"}, ErrTurboBulk) {
		t.Error("Error must match ErrTurboBulk")
	}
}

func TestAuthHeaderByTokenVersion(t *testing.T) {
	cases := map[string]string{
		"nbt_key.plaintext":                        "Bearer nbt_key.plaintext",
		"0123456789abcdef0123456789abcdef01234567": "Token 0123456789abcdef0123456789abcdef01234567",
	}
	for token, want := range cases {
		var got string
		client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = r.Header.Get("Authorization")
			w.Write([]byte(`[]`))
		}), WithToken(token))
		if _, err := client.Models(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("token %q: Authorization = %q, want %q", token, got, want)
		}
	}
}

func TestUserAgent(t *testing.T) {
	var got string
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("User-Agent")
		w.Write([]byte(`[]`))
	}), WithUserAgent("my-sync/2.1"))
	if _, err := client.Models(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got != "my-sync/2.1 netbox-turbobulk-go/"+Version {
		t.Errorf("User-Agent = %q", got)
	}
	plain, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("User-Agent")
		w.Write([]byte(`[]`))
	}))
	if _, err := plain.Models(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got != "netbox-turbobulk-go/"+Version {
		t.Errorf("default User-Agent = %q", got)
	}
}

func TestStringRedactsToken(t *testing.T) {
	c, err := New(WithBaseURL("https://nb.example.com"), WithToken("nbt_abcdef.0123456789"))
	if err != nil {
		t.Fatal(err)
	}
	if s := c.String(); strings.Contains(s, "abcdef.0123456789") || !strings.Contains(s, "nbt_") {
		t.Errorf("String() = %q leaks or hides too much", s)
	}
}

func TestZeroTimeoutsRejected(t *testing.T) {
	for name, opt := range map[string]Option{
		"request": WithRequestTimeout(0), "upload": WithUploadTimeout(0),
		"download": WithDownloadTimeout(0), "grace": WithPollFailureGrace(0),
	} {
		if _, err := New(WithBaseURL("https://x"), WithToken("t"), opt); err == nil {
			t.Errorf("%s: zero accepted", name)
		}
	}
	if _, err := New(WithBaseURL("https://x"), WithToken("t"), WithHTTPClient(nil)); err == nil {
		t.Error("nil http client accepted")
	}
}

func TestInsecureSkipVerifyNeedsHTTPTransport(t *testing.T) {
	rt := roundTripFunc(func(_ *http.Request) (*http.Response, error) { return nil, errors.New("no") })
	_, err := New(WithBaseURL("https://x"), WithToken("t"), WithHTTPClient(&http.Client{Transport: rt}), WithInsecureSkipVerify(true))
	if err == nil || !strings.Contains(err.Error(), "cannot modify") {
		t.Fatalf("expected transport error, got %v", err)
	}
	c, err := New(WithBaseURL("https://x"), WithToken("t"), WithInsecureSkipVerify(true))
	if err != nil {
		t.Fatal(err)
	}
	tr := c.httpClient.Transport.(*http.Transport)
	if tr.TLSClientConfig == nil || !tr.TLSClientConfig.InsecureSkipVerify {
		t.Error("InsecureSkipVerify not applied")
	}
	// The shared default transport must not have been mutated.
	if shared := defaultTransport().(*http.Transport); shared.TLSClientConfig != nil && shared.TLSClientConfig.InsecureSkipVerify {
		t.Error("default transport was mutated")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCheckResponseClassification(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		token  string
		check  func(t *testing.T, err error)
	}{
		{"401 invalid token", 401, `{"detail":"Invalid token"}`, "legacy", func(t *testing.T, err error) {
			var authErr *AuthenticationError
			if !errors.As(err, &authErr) || authErr.StatusCode != 401 || authErr.Hint == "" || !errors.Is(err, ErrAuthentication) {
				t.Fatalf("got %T %v", err, err)
			}
		}},
		{"403 invalid token v2 no hint", 403, `{"detail":"Invalid token"}`, "nbt_a.b", func(t *testing.T, err error) {
			var authErr *AuthenticationError
			if !errors.As(err, &authErr) || authErr.Hint != "" {
				t.Fatalf("got %T %v", err, err)
			}
		}},
		{"403 permission", 403, `{"detail":"User lacks permission: dcim.add_site"}`, "nbt_a.b", func(t *testing.T, err error) {
			var permErr *PermissionDeniedError
			if !errors.As(err, &permErr) || !errors.Is(err, ErrPermissionDenied) || !strings.Contains(permErr.Detail, "dcim.add_site") {
				t.Fatalf("got %T %v", err, err)
			}
		}},
		{"403 read-only token", 403, `{"detail":"This API token is read-only (write_enabled=False) and cannot perform bulk write operations."}`, "nbt_a.b", func(t *testing.T, err error) {
			if !errors.Is(err, ErrPermissionDenied) {
				t.Fatalf("got %T %v", err, err)
			}
		}},
		{"403 writes disabled", 403, `{"detail":"TurboBulk write operations are disabled. Set 'enable_writes' to True in PLUGINS_CONFIG to enable."}`, "nbt_a.b", func(t *testing.T, err error) {
			var apiErr *APIError
			if !errors.Is(err, ErrWritesDisabled) || !errors.As(err, &apiErr) || apiErr.ErrorType != ErrorTypeWritesDisabled {
				t.Fatalf("got %T %v", err, err)
			}
			if errors.Is(err, ErrAuthentication) {
				t.Error("writes-disabled must not read as an auth failure")
			}
		}},
		{"400 typed error", 400, `{"error":"Model users.token is a protected NetBox model...","error_type":"model_write_denied"}`, "nbt_a.b", func(t *testing.T, err error) {
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.ErrorType != ErrorTypeModelWriteDenied || apiErr.StatusCode != 400 {
				t.Fatalf("got %T %v", err, err)
			}
			if !strings.Contains(err.Error(), "model_write_denied") || !strings.Contains(err.Error(), "protected") {
				t.Errorf("message = %q", err)
			}
		}},
		{"400 DRF field errors", 400, `{"model":["This field is required."],"mode":["\"x\" is not a valid choice."]}`, "nbt_a.b", func(t *testing.T, err error) {
			var apiErr *APIError
			if !errors.As(err, &apiErr) || !strings.Contains(apiErr.Message, "mode:") || !strings.Contains(apiErr.Message, "model: This field is required.") {
				t.Fatalf("got %T %v", err, err)
			}
		}},
		{"413 file size", 413, `{"error_type":"file_size_exceeded","message":"File size (5) exceeds maximum allowed size (1)","file_size":5,"max_size":1}`, "nbt_a.b", func(t *testing.T, err error) {
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.ErrorType != ErrorTypeFileSizeExceeded || !strings.Contains(apiErr.Message, "exceeds") {
				t.Fatalf("got %T %v", err, err)
			}
		}},
		{"500 html", 500, `<html>Server Error</html>`, "nbt_a.b", func(t *testing.T, err error) {
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.StatusCode != 500 || apiErr.Fields != nil || !strings.Contains(apiErr.Message, "Server Error") {
				t.Fatalf("got %T %v", err, err)
			}
		}},
		{"404 job", 404, `{"detail":"No Job matches the given query."}`, "nbt_a.b", func(t *testing.T, err error) {
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.StatusCode != 404 || apiErr.Message != "No Job matches the given query." {
				t.Fatalf("got %T %v", err, err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}), WithToken(tc.token))
			_, err := client.GetJob(context.Background(), "00000000-0000-0000-0000-000000000000")
			if err == nil {
				t.Fatal("expected an error")
			}
			if !errors.Is(err, ErrTurboBulk) {
				t.Errorf("error does not match ErrTurboBulk: %v", err)
			}
			tc.check(t, err)
		})
	}
}

func TestRetryOnTransientStatusHonorsRetryAfter(t *testing.T) {
	var calls int
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		if calls < 3 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte(`[]`))
	}), WithRetry(RetryPolicy{MaxAttempts: 5, Backoff: time.Millisecond, Statuses: []int{503}, RespectRetryAfter: true}))
	if _, err := client.Models(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != 3 {
		t.Errorf("calls = %d, want 3", calls)
	}
}

func TestRetryExhaustedReportsAttempts(t *testing.T) {
	var calls int
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusBadGateway)
	}), WithRetry(RetryPolicy{MaxAttempts: 3, Backoff: time.Millisecond, Statuses: []int{502}}))
	_, err := client.Models(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 502 || apiErr.Attempts != 3 || calls != 3 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestNoRetryOn500(t *testing.T) {
	var calls int
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusInternalServerError)
	}), WithRetry(DefaultRetryPolicy()))
	if _, err := client.Models(context.Background()); err == nil {
		t.Fatal("expected error")
	}
	if calls != 1 {
		t.Errorf("calls = %d, want 1", calls)
	}
}

func TestRetryTransportErrorThenSuccess(t *testing.T) {
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		if calls == 1 {
			// Hijack and close: a transport-level failure for the client.
			hj, _ := w.(http.Hijacker)
			conn, _, _ := hj.Hijack()
			conn.Close()
			return
		}
		w.Write([]byte(`[]`))
	}))
	t.Cleanup(server.Close)
	policy := DefaultRetryPolicy()
	policy.Backoff = time.Millisecond
	client, err := New(WithBaseURL(server.URL), WithToken("nbt_a.b"), WithRetry(policy))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Models(context.Background()); err != nil {
		t.Fatalf("expected recovery, got %v", err)
	}
	if calls != 2 {
		t.Errorf("calls = %d", calls)
	}
}

func TestAttemptTimeoutIsNotRetried(t *testing.T) {
	var calls atomic.Int32
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		time.Sleep(200 * time.Millisecond)
		w.Write([]byte(`[]`))
	}), WithRetry(RetryPolicy{MaxAttempts: 4, Backoff: time.Millisecond, RetryTransportErrors: true}), WithRequestTimeout(30*time.Millisecond))
	start := time.Now()
	_, err := client.Models(context.Background())
	var connErr *ConnectionError
	if !errors.As(err, &connErr) || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrConnection) {
		t.Fatalf("got %T %v", err, err)
	}
	if calls.Load() != 1 {
		t.Errorf("calls = %d, want 1 (a timed-out attempt must not be retried)", calls.Load())
	}
	if time.Since(start) > time.Second {
		t.Error("retry schedule ran despite timeout")
	}
}

func TestCanceledContextIsFinal(t *testing.T) {
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(100 * time.Millisecond)
		w.Write([]byte(`[]`))
	}), WithRetry(DefaultRetryPolicy()))
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(10 * time.Millisecond); cancel() }()
	_, err := client.Models(ctx)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrConnection) {
		t.Fatalf("got %v", err)
	}
}

func TestRetryPolicySchedule(t *testing.T) {
	p := DefaultRetryPolicy()
	want := []time.Duration{0, 0, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for attempt := 1; attempt <= len(want); attempt++ {
		if got := p.delayBefore(attempt); got != want[attempt-1] {
			t.Errorf("attempt %d: delay %v, want %v", attempt, got, want[attempt-1])
		}
	}
	if (RetryPolicy{}).attempts() != 1 {
		t.Error("zero policy should attempt once")
	}
	resp := &http.Response{Header: http.Header{"Retry-After": []string{"7"}}}
	if d, ok := retryAfter(resp, time.Now()); !ok || d != 7*time.Second {
		t.Errorf("Retry-After seconds: %v %v", d, ok)
	}
	when := time.Now().Add(90 * time.Second).UTC().Format(http.TimeFormat)
	resp.Header.Set("Retry-After", when)
	if d, ok := retryAfter(resp, time.Now()); !ok || d < 80*time.Second || d > 91*time.Second {
		t.Errorf("Retry-After date: %v %v", d, ok)
	}
	resp.Header.Set("Retry-After", "garbage")
	if _, ok := retryAfter(resp, time.Now()); ok {
		t.Error("garbage Retry-After accepted")
	}
}

func TestNewRequestAndDoEscapeHatch(t *testing.T) {
	client, server := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/status/" || r.Header.Get("Authorization") == "" {
			w.WriteHeader(500)
			return
		}
		w.Write([]byte(`{"ok":true}`))
	}))
	for _, target := range []string{"/api/status/", "api/status/", server.URL + "/api/status/"} {
		req, err := client.NewRequest(context.Background(), http.MethodGet, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.CheckResponse(resp); err != nil {
			t.Fatalf("%s: %v", target, err)
		}
		resp.Body.Close()
	}
}
