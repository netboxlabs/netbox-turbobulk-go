package turbobulk

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// Client is a TurboBulk API client. Construct one with New.
//
// A Client is safe for concurrent use by multiple goroutines, on the condition
// that its fields are not modified after New returns. Both exported fields are
// read on every request — BaseURL to build the URL, Token to build the
// Authorization header — so assigning to either while a call is in flight is a
// data race under the [Go memory model], not merely a late-applied setting.
// Nothing in the package synchronizes them, because a client's target and
// credential are not expected to change during its life. To talk to a different
// instance or with a different token, build a second Client.
//
// They are exported because reading them is useful: BaseURL for logging what a
// program connected to, and both together for issuing a request against a NetBox
// endpoint this client does not wrap.
//
// [Go memory model]: https://go.dev/ref/mem
type Client struct {
	// BaseURL is the NetBox base URL with any trailing slash removed.
	// Read-only after New; see the type's doc comment.
	BaseURL string
	// Token is the API token used to authenticate. Read-only after New; see the
	// type's doc comment. Printing a Client does not reveal it — String
	// redacts it — but reading the field obviously does, so treat it with the
	// care any credential deserves.
	Token string

	httpClient *http.Client
	progress   func(Progress)
}

// String implements fmt.Stringer, redacting Token so that printing a Client —
// with %v, %+v, fmt.Print, or as a field of some larger value being logged —
// cannot spill the credential into a log. It reports whether a token is set and
// which format it appears to be, both of which are useful when diagnosing a 401
// or 403 and neither of which is secret.
//
// Redaction is the default rather than an opt-in Redacted method, which is what
// [url.URL] offers, because URL.String has to keep producing a valid URL and so
// cannot redact; Client has no such competing contract, and a credential is
// better protected by default than on request.
//
// This covers the verbs that appear in logging. It cannot cover %#v, which
// formats the struct fields directly and ignores Stringer — that stays a
// deliberate debugging escape hatch, exactly as it is for url.URL.
func (c *Client) String() string {
	if c == nil {
		return "<nil>"
	}
	token := "unset"
	switch {
	case c.Token == "":
	case strings.HasPrefix(c.Token, "nbt_"):
		token = `redacted (v2, "nbt_" prefix)`
	default:
		token = "redacted (legacy format)"
	}
	return fmt.Sprintf("turbobulk.Client{BaseURL: %q, Token: %s}", c.BaseURL, token)
}

// New constructs a Client. The base URL and token come from WithBaseURL and
// WithToken, falling back to the NETBOX_URL and NETBOX_TOKEN environment
// variables. Both are required; New returns an error if either is missing.
func New(opts ...ClientOption) (*Client, error) {
	var cfg clientConfig
	for _, o := range opts {
		o.applyClient(&cfg)
	}

	baseURL := cfg.baseURL
	if baseURL == "" {
		baseURL = os.Getenv("NETBOX_URL")
	}
	baseURL = strings.TrimRight(baseURL, "/")

	token := cfg.token
	if token == "" {
		token = os.Getenv("NETBOX_TOKEN")
	}

	if baseURL == "" {
		return nil, &ValidationError{Msg: "turbobulk: NetBox URL required (use WithBaseURL or set NETBOX_URL)"}
	}
	if token == "" {
		return nil, &ValidationError{Msg: "turbobulk: API token required (use WithToken or set NETBOX_TOKEN)"}
	}

	hc := cfg.httpClient
	if hc == nil {
		hc = &http.Client{}
		// Only a stock transport can carry the header timeout. When the
		// program has replaced http.DefaultTransport (httpmock does), the
		// nil Transport keeps requests going through the replacement.
		if tr, ok := http.DefaultTransport.(*http.Transport); ok {
			tr = tr.Clone()
			tr.ResponseHeaderTimeout = defaultResponseHeaderTimeout
			hc.Transport = tr
		}
	} else {
		clone := *hc
		hc = &clone
	}
	if cfg.insecureSkipVerify {
		rt := hc.Transport
		if rt == nil {
			rt = http.DefaultTransport
		}
		tr, ok := rt.(*http.Transport)
		if !ok {
			// Replacing a wrapping transport would silently drop what it
			// does, such as tracing, proxying, or retries.
			return nil, &ValidationError{Msg: fmt.Sprintf(
				"turbobulk: WithInsecureSkipVerify needs an *http.Transport, but the client's transport is %T; "+
					"set InsecureSkipVerify in that transport's TLS config instead", rt)}
		}
		tr = tr.Clone()
		if tr.TLSClientConfig == nil {
			tr.TLSClientConfig = &tls.Config{}
		}
		tr.TLSClientConfig.InsecureSkipVerify = true
		hc.Transport = tr
	}
	// Redirects are followed manually so that whether to send the Authorization
	// header can be decided again for the target: http.Client would carry it
	// across to a presigned cloud-storage URL. See Client.getDownload.
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	return &Client{
		BaseURL:    baseURL,
		Token:      token,
		httpClient: hc,
		progress:   cfg.progress,
	}, nil
}

// apiBase returns the TurboBulk plugin API root.
func (c *Client) apiBase() string {
	return c.BaseURL + "/api/plugins/turbobulk"
}

// apiPath builds a TurboBulk plugin API URL from path segments, appending the
// trailing slash every endpoint expects.
//
// Each segment is escaped with url.PathEscape, which "escapes the string so it
// can be safely placed inside a URL path segment, replacing special characters
// (including /) with %XX sequences as needed". That is what keeps a
// caller-supplied model name or job ID as data: without it a value containing
// "/", "?", or "#" silently rewrites the request target, so a job ID of
// "../../../api/dcim/sites" would address a different API tree and a model of
// "dcim.site?x=1" would inject a query string.
//
// Literal segments such as "jobs" pass through unchanged, so escaping every
// segment uniformly costs nothing and leaves no site where the escaping can be
// forgotten.
func (c *Client) apiPath(segments ...string) string {
	var b strings.Builder
	b.WriteString(c.apiBase())
	for _, s := range segments {
		b.WriteByte('/')
		b.WriteString(url.PathEscape(s))
	}
	b.WriteByte('/')
	return b.String()
}

// authHeader returns the Authorization header value for the configured token.
// v2 tokens (prefix "nbt_") use Bearer; legacy tokens use Token.
func (c *Client) authHeader() string {
	if strings.HasPrefix(c.Token, "nbt_") {
		return "Bearer " + c.Token
	}
	return "Token " + c.Token
}

// newRequest builds an authenticated request.
func (c *Client) newRequest(ctx context.Context, method, rawURL string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, &ConnectionError{Op: "build request", Err: err}
	}
	req.Header.Set("Authorization", c.authHeader())
	return req, nil
}

// do sends a request and converts transport failures into *ConnectionError.
func (c *Client) do(req *http.Request, op string) (*http.Response, error) {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, &ConnectionError{Op: op, Err: err}
	}
	return resp, nil
}

// get issues an authenticated GET and decodes a JSON response into out.
func (c *Client) get(ctx context.Context, rawURL string, params url.Values, out any) error {
	if len(params) > 0 {
		sep := "?"
		if strings.Contains(rawURL, "?") {
			sep = "&"
		}
		rawURL += sep + params.Encode()
	}
	req, err := c.newRequest(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	resp, err := c.do(req, "GET "+rawURL)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if err := c.checkResponse(resp); err != nil {
		return err
	}
	return decodeJSON(resp, out)
}

// postJSON issues an authenticated POST with a JSON body. It returns the
// response so callers can inspect the status code, and does not check for
// errors — export needs to handle 304 before error checking.
func (c *Client) postJSON(ctx context.Context, rawURL string, body any) (*http.Response, error) {
	buf, err := json.Marshal(body)
	if err != nil {
		return nil, &ValidationError{Msg: "turbobulk: encoding request body", Err: err}
	}
	req, err := c.newRequest(ctx, http.MethodPost, rawURL, bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	return c.do(req, "POST "+rawURL)
}

// postMultipart issues an authenticated multipart/form-data POST, streaming the
// file at dataPath under the "file" key alongside the supplied form fields.
func (c *Client) postMultipart(ctx context.Context, rawURL string, form url.Values, dataPath string) (*http.Response, error) {
	f, err := os.Open(dataPath)
	if err != nil {
		// The *fs.PathError from os.Open already names the path and the
		// reason, so neither is repeated here. Keeping it as the cause is what
		// lets a caller tell a missing file from an unreadable one, rather
		// than string-matching this message.
		return nil, &ValidationError{Msg: "turbobulk: opening data file", Err: err}
	}

	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)

	go func() {
		// Read-only handle: nothing is buffered, so a close error cannot mean
		// lost data and there is no caller left to report it to.
		defer func() { _ = f.Close() }()
		// Repeated keys are preserved: url.Values maps a key to a slice and
		// every element becomes its own form field.
		for key, vals := range form {
			for _, v := range vals {
				if err := mw.WriteField(key, v); err != nil {
					pw.CloseWithError(err)
					return
				}
			}
		}
		part, err := createFilePart(mw, filepath.Base(dataPath))
		if err != nil {
			pw.CloseWithError(err)
			return
		}
		if _, err := io.Copy(part, f); err != nil {
			pw.CloseWithError(err)
			return
		}
		pw.CloseWithError(mw.Close())
	}()

	req, err := c.newRequest(ctx, http.MethodPost, rawURL, pr)
	if err != nil {
		// Unblocks the goroutine above, which is otherwise left writing into a
		// pipe nobody will read. *io.PipeReader.Close cannot fail.
		_ = pr.Close()
		return nil, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	return c.do(req, "POST "+rawURL)
}

// createFilePart writes the file part header with an explicit content type,
// matching the Python client's application/octet-stream.
func createFilePart(mw *multipart.Writer, filename string) (io.Writer, error) {
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition",
		fmt.Sprintf(`form-data; name="file"; filename=%q`, filename))
	h.Set("Content-Type", "application/octet-stream")
	return mw.CreatePart(h)
}

// checkResponse converts a non-2xx response from NetBox into the appropriate
// error type. It mirrors the Python client's _raise_for_status.
//
// Use it only on a response to a request this client authenticated. A 401 or 403
// here is about the configured token, which is what licenses the *AuthError and
// its token-format hint. For a response from a host this client sent no
// credential to, use checkUnauthenticatedResponse.
func (c *Client) checkResponse(resp *http.Response) error {
	if isSuccess(resp.StatusCode) {
		return nil
	}

	body := readErrorBody(resp)

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		detail := extractDetail(body)

		// A disabled-writes 403 is a configuration problem, not an auth
		// failure, and must not be reported as *AuthError.
		if strings.Contains(strings.ToLower(detail), "write operations are disabled") {
			return &HTTPError{StatusCode: resp.StatusCode, Status: resp.Status, Body: body}
		}

		// Phrased as a lowercase, unpunctuated fragment so AuthError.Error can
		// splice it into a single line. It used to be a two-sentence paragraph
		// separated from the message by a blank line, which put newlines in an
		// error string.
		hint := ""
		if !strings.HasPrefix(c.Token, "nbt_") {
			hint = `token does not start with "nbt_"; v2 tokens (the default in NetBox 4.5+) ` +
				"must be sent in full as nbt_<key>.<plaintext>, see " +
				"https://github.com/netboxlabs/netbox-turbobulk-public#authentication"
		}
		return &AuthError{StatusCode: resp.StatusCode, Detail: detail, Hint: hint}
	}

	return &HTTPError{StatusCode: resp.StatusCode, Status: resp.Status, Body: body}
}

// checkUnauthenticatedResponse converts a non-2xx response into *HTTPError, and
// never into *AuthError.
//
// It is for an export download from a cloud-storage host, which Client.getDownload
// sends without the Authorization header. A 401 or 403 from there is about the
// presigned URL — expired, clock skew, a signature the provider rejected — and has
// nothing to do with the NetBox token, which was not sent. Running checkResponse on
// it would produce an *AuthError advising the caller to check a credential that was
// not involved, and send them to the token-format documentation for a problem fixed
// by re-exporting.
func checkUnauthenticatedResponse(resp *http.Response) error {
	if isSuccess(resp.StatusCode) {
		return nil
	}
	return &HTTPError{
		StatusCode: resp.StatusCode,
		Status:     resp.Status,
		Body:       readErrorBody(resp),
	}
}

// isSuccess reports whether code is a 2xx status.
func isSuccess(code int) bool { return code >= 200 && code < 300 }

// readErrorBody reads an error response body, capped so a large or endless one
// cannot exhaust memory. A read failure yields no body rather than displacing the
// status, which is the more useful half.
func readErrorBody(resp *http.Response) []byte {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return body
}

// extractDetail pulls the "detail" field out of an error body, returning an
// empty string when the body is not JSON or has no such field.
func extractDetail(body []byte) string {
	var payload struct {
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return ""
	}
	return payload.Detail
}

// decodeJSON decodes a response body into out, treating an empty body as a
// no-op.
func decodeJSON(resp *http.Response, out any) error {
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return &ConnectionError{Op: "read response body", Err: err}
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return &ValidationError{Msg: "turbobulk: decoding response", Err: err}
	}
	return nil
}
