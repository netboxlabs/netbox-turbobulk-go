package turbobulk

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// Defaults applied when the corresponding option or request field is unset.
const (
	// DefaultPollInterval is the nominal delay between job status polls. The
	// real delay backs off around it; see [PollBackoff].
	DefaultPollInterval = time.Second
	// DefaultJobTimeout bounds how long a wait for job completion may take. It
	// matches the Python client's timeout=3600 default.
	DefaultJobTimeout = time.Hour
	// DefaultPollFailureGrace is how long consecutive transient failures to
	// read a job's status are tolerated before the wait gives up.
	DefaultPollFailureGrace = 30 * time.Second
	// DefaultRequestTimeout bounds a single API request (not a whole job).
	DefaultRequestTimeout = 120 * time.Second
	// DefaultUploadTimeout bounds one load or delete submission, including
	// streaming the data file.
	DefaultUploadTimeout = 30 * time.Minute
	// DefaultDownloadTimeout bounds one export download, which for a large
	// table takes far longer than an API call.
	DefaultDownloadTimeout = 30 * time.Minute
	// DefaultMaxIdleConnsPerHost is raised from net/http's default of 2, since
	// callers commonly run several operations concurrently against one NetBox.
	DefaultMaxIdleConnsPerHost = 16
)

// apiPathPrefix is the TurboBulk plugin's API root, relative to the NetBox
// base URL.
const apiPathPrefix = "/api/plugins/turbobulk"

// maxErrorBodyBytes caps how much of an error response body is captured.
const maxErrorBodyBytes = 64 << 10

// productToken identifies this library in the User-Agent header. Server-side
// request logs can tell TurboBulk clients (and their versions) apart by it.
const productToken = "netbox-turbobulk-go/" + Version

// Client is a TurboBulk API client. It is safe for concurrent use.
type Client struct {
	baseURL    string
	apiBase    string
	token      string
	authHeader string
	userAgent  string
	progress   ProgressFunc

	httpClient *http.Client
	// downloadClient shares httpClient's transport but never follows
	// redirects, so a presigned storage URL can be fetched without the
	// Authorization header.
	downloadClient *http.Client

	retry            RetryPolicy
	requestTimeout   time.Duration
	uploadTimeout    time.Duration
	downloadTimeout  time.Duration
	pollBackoff      PollBackoff
	pollFailureGrace time.Duration
	logger           *slog.Logger

	insecureSkipVerify bool
}

// Option configures a [Client].
type Option func(*Client) error

// WithBaseURL sets the NetBox base URL, e.g.
// "https://your-instance.cloud.netboxapp.com". Overrides NETBOX_URL.
func WithBaseURL(baseURL string) Option {
	return func(c *Client) error {
		c.baseURL = baseURL
		return nil
	}
}

// WithToken sets the NetBox API token. Overrides NETBOX_TOKEN. v2 tokens
// (starting with "nbt_") are sent as Bearer credentials; anything else uses the
// legacy Token scheme.
func WithToken(token string) Option {
	return func(c *Client) error {
		c.token = token
		return nil
	}
}

// WithHTTPClient supplies the underlying *http.Client, for custom transports,
// proxies or instrumentation. Its redirect policy is left alone for API calls;
// export downloads always follow redirects manually so the token is never sent
// to storage.
//
// Do not set http.Client.Timeout to a value shorter than a bulk upload or
// download can take: it applies to every request. Use [WithRequestTimeout],
// [WithUploadTimeout] and [WithDownloadTimeout] instead.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) error {
		if hc == nil {
			return errorf("WithHTTPClient: client must not be nil")
		}
		c.httpClient = hc
		return nil
	}
}

// WithInsecureSkipVerify disables TLS certificate verification, the equivalent
// of the Python client's verify_ssl=False. Use it only against instances with
// self-signed certificates. The relaxed setting also applies to export
// downloads redirected to cloud storage, which share the transport.
//
// It requires an *http.Transport (the default, or the one in a client passed to
// [WithHTTPClient]); New returns an error for any other RoundTripper rather than
// silently replacing it.
func WithInsecureSkipVerify(skip bool) Option {
	return func(c *Client) error {
		c.insecureSkipVerify = skip
		return nil
	}
}

// WithUserAgent identifies the calling application in the User-Agent header,
// e.g. "my-sync-tool/2.1". The library's own product token is appended, so the
// header reads "my-sync-tool/2.1 netbox-turbobulk-go/0.1.0" and server logs can
// attribute requests to both.
func WithUserAgent(application string) Option {
	return func(c *Client) error {
		application = strings.TrimSpace(application)
		if application == "" {
			c.userAgent = productToken
		} else {
			c.userAgent = application + " " + productToken
		}
		return nil
	}
}

// WithProgress sets a default progress callback used by any request that does
// not supply its own. See [LogProgress].
func WithProgress(fn ProgressFunc) Option {
	return func(c *Client) error {
		c.progress = fn
		return nil
	}
}

// WithRetry replaces the retry policy. Start from [DefaultRetryPolicy]:
//
//	policy := turbobulk.DefaultRetryPolicy()
//	policy.MaxAttempts = 3
//	client, err := turbobulk.New(turbobulk.WithRetry(policy))
//
// The policy replaces the default as written; fields left zero mean what
// their documentation says (for example MaxAttempts 0 means one attempt and
// an empty Statuses means no status is retried). To tweak one field of the
// default policy, use [WithRetryOptions] or start from [DefaultRetryPolicy].
func WithRetry(policy RetryPolicy) Option {
	return func(c *Client) error {
		c.retry = policy
		return nil
	}
}

// WithRetryOptions adjusts the default retry policy instead of replacing it:
// the default is passed to fn, and fn's changes are kept.
//
//	turbobulk.WithRetryOptions(func(p *turbobulk.RetryPolicy) { p.MaxAttempts = 8 })
func WithRetryOptions(fn func(*RetryPolicy)) Option {
	return func(c *Client) error {
		if fn == nil {
			return errorf("WithRetryOptions: fn is required")
		}
		policy := DefaultRetryPolicy()
		fn(&policy)
		c.retry = policy
		return nil
	}
}

// WithoutRetry disables retries, so every request is attempted exactly once.
func WithoutRetry() Option {
	return func(c *Client) error {
		c.retry = RetryPolicy{MaxAttempts: 1}
		return nil
	}
}

// WithRequestTimeout bounds a single API request. It does not bound a whole
// job: polling makes many short requests, each governed by this timeout, while
// the job as a whole is bounded by the request's Timeout field.
//
// A negative value removes the library's timeout, leaving only the caller's
// context. Zero is rejected because it reads as both "default" and "none".
// Defaults to [DefaultRequestTimeout].
func WithRequestTimeout(d time.Duration) Option {
	return func(c *Client) error {
		if d == 0 {
			return errorf("WithRequestTimeout: use a negative duration to disable the timeout")
		}
		c.requestTimeout = d
		return nil
	}
}

// WithUploadTimeout bounds one load or delete submission, including the time
// spent streaming the data file. A negative value removes the library's
// timeout. Defaults to [DefaultUploadTimeout].
func WithUploadTimeout(d time.Duration) Option {
	return func(c *Client) error {
		if d == 0 {
			return errorf("WithUploadTimeout: use a negative duration to disable the timeout")
		}
		c.uploadTimeout = d
		return nil
	}
}

// WithDownloadTimeout bounds one export download. A negative value removes the
// library's timeout. Defaults to [DefaultDownloadTimeout].
func WithDownloadTimeout(d time.Duration) Option {
	return func(c *Client) error {
		if d == 0 {
			return errorf("WithDownloadTimeout: use a negative duration to disable the timeout")
		}
		c.downloadTimeout = d
		return nil
	}
}

// WithPollBackoff replaces the default job-polling backoff. Per-call overrides
// go in [WaitOptions.Backoff].
func WithPollBackoff(backoff PollBackoff) Option {
	return func(c *Client) error {
		c.pollBackoff = backoff
		return nil
	}
}

// WithPollFailureGrace sets how long consecutive transient failures to read a
// job's status (transport errors, 429, 5xx) are tolerated while waiting for a
// job, on top of the per-request retry policy. The window resets on every
// successful read. A negative value makes the first failure fatal. Defaults to
// [DefaultPollFailureGrace].
func WithPollFailureGrace(d time.Duration) Option {
	return func(c *Client) error {
		if d == 0 {
			return errorf("WithPollFailureGrace: use a negative duration to disable the grace period")
		}
		c.pollFailureGrace = d
		return nil
	}
}

// WithLogger attaches a logger for the library's own diagnostics — retries,
// poll delays, download redirects — all at debug level. It is separate from
// [WithProgress], which reports user-facing job status.
func WithLogger(logger *slog.Logger) Option {
	return func(c *Client) error {
		c.logger = logger
		return nil
	}
}

// New creates a client. The base URL and token fall back to the NETBOX_URL and
// NETBOX_TOKEN environment variables; both are required.
func New(opts ...Option) (*Client, error) {
	// Defaults are seeded first so every option replaces exactly the setting
	// it names: WithRetry(policy) installs that policy as written, and a
	// zero field in it means what the field's documentation says.
	c := &Client{
		userAgent:        productToken,
		retry:            DefaultRetryPolicy(),
		requestTimeout:   DefaultRequestTimeout,
		uploadTimeout:    DefaultUploadTimeout,
		downloadTimeout:  DefaultDownloadTimeout,
		pollFailureGrace: DefaultPollFailureGrace,
		logger:           slog.New(discardHandler{}),
	}

	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(c); err != nil {
			return nil, err
		}
	}

	if c.baseURL == "" {
		c.baseURL = os.Getenv("NETBOX_URL")
	}
	if c.token == "" {
		c.token = os.Getenv("NETBOX_TOKEN")
	}
	c.baseURL = strings.TrimRight(strings.TrimSpace(c.baseURL), "/")
	c.token = strings.TrimSpace(c.token)
	if c.baseURL == "" {
		return nil, errorf("NetBox URL required (pass WithBaseURL or set NETBOX_URL)")
	}
	if !strings.HasPrefix(c.baseURL, "http://") && !strings.HasPrefix(c.baseURL, "https://") {
		return nil, errorf("NetBox URL must start with http:// or https://, got %q", c.baseURL)
	}
	if c.token == "" {
		return nil, errorf("API token required (pass WithToken or set NETBOX_TOKEN)")
	}
	c.apiBase = c.baseURL + apiPathPrefix

	if isV2Token(c.token) {
		c.authHeader = "Bearer " + c.token
	} else {
		c.authHeader = "Token " + c.token
	}

	if c.logger == nil {
		c.logger = slog.New(discardHandler{})
	}

	if c.httpClient == nil {
		c.httpClient = &http.Client{Transport: defaultTransport()}
	}
	if c.insecureSkipVerify {
		if err := c.applyInsecureTransport(); err != nil {
			return nil, err
		}
	}

	noRedirect := *c.httpClient
	noRedirect.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	c.downloadClient = &noRedirect

	return c, nil
}

func (c *Client) applyInsecureTransport() error {
	base := c.httpClient.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	tr, ok := base.(*http.Transport)
	if !ok {
		return errorf("WithInsecureSkipVerify: cannot modify a %T transport; configure TLS on your own http.Client instead", base)
	}
	clone := tr.Clone()
	if clone.TLSClientConfig == nil {
		clone.TLSClientConfig = &tls.Config{} //nolint:gosec // caller asked for it
	}
	clone.TLSClientConfig.InsecureSkipVerify = true
	updated := *c.httpClient
	updated.Transport = clone
	c.httpClient = &updated
	return nil
}

// defaultTransport is shared by every client that supplies no http.Client of
// its own, the way net/http shares http.DefaultTransport: a transport owns a
// connection pool, and one per client would forfeit reuse and leak pools when
// clients are created in a loop.
var defaultTransport = sync.OnceValue(func() http.RoundTripper {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		// Something replaced http.DefaultTransport (httpmock does); keep using it.
		return http.DefaultTransport
	}
	transport := base.Clone()
	transport.MaxIdleConnsPerHost = DefaultMaxIdleConnsPerHost
	transport.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	// A server that accepts the connection and never answers must not hang a
	// call forever when the caller disabled the per-request timeout.
	transport.ResponseHeaderTimeout = 5 * time.Minute
	return transport
})

// discardHandler drops every record, so an unconfigured logger costs nothing.
type discardHandler struct{}

// Enabled reports false so nothing is ever logged.
func (discardHandler) Enabled(context.Context, slog.Level) bool { return false }

// Handle discards the record.
func (discardHandler) Handle(context.Context, slog.Record) error { return nil }

// WithAttrs returns the handler unchanged.
func (h discardHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

// WithGroup returns the handler unchanged.
func (h discardHandler) WithGroup(string) slog.Handler { return h }

func isV2Token(token string) bool { return strings.HasPrefix(token, "nbt_") }

// BaseURL returns the NetBox base URL, without a trailing slash.
func (c *Client) BaseURL() string { return c.baseURL }

// APIBase returns the TurboBulk API root, e.g.
// "https://netbox.example.com/api/plugins/turbobulk".
func (c *Client) APIBase() string { return c.apiBase }

// UserAgent returns the User-Agent header the client sends.
func (c *Client) UserAgent() string { return c.userAgent }

// String describes the client without revealing the token.
func (c *Client) String() string {
	return fmt.Sprintf("turbobulk.Client{%s, token=%s}", c.baseURL, redactToken(c.token))
}

func redactToken(token string) string {
	if len(token) <= 8 {
		return "****"
	}
	return token[:4] + "…" + token[len(token)-4:]
}

// Bool returns a pointer to b, for the tri-state request fields (for example
// CreateChangelogs, DispatchEvents, ApplySaveHooks, CascadeNullableFKs), where
// nil leaves the server default in place.
func Bool(b bool) *bool { return &b }

// progressFor returns the callback for a request, falling back to the
// client-wide default.
func (c *Client) progressFor(fn ProgressFunc) ProgressFunc {
	if fn != nil {
		return fn
	}
	return c.progress
}
