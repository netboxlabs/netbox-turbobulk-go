package turbobulk

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
)

// exportBody is the JSON payload of an export request. The fields and their tags
// mirror the export parameter table in docs/api-reference.md, in the same order,
// so the two can be read side by side when the endpoint changes.
//
// It replaced a map[string]any that every export option wrote a key into. The map
// worked, but the payload's shape existed nowhere: answering "what does Export
// send?" meant reading Export plus nine scattered option functions, and a value
// put in had to be asserted back out — r.body["check_cache_only"].(bool) — which
// a key typo would satisfy with a silent zero value.
//
// omitempty is right for the optional fields because each has a documented
// server-side default, so an absent key and a zero value mean the same thing. The
// include_* flags are the exception and carry no omitempty: their server default
// is true, so omitting a false would invert them, and it is what lets
// WithIncludeTags(false) reach the wire as false instead of vanishing.
type exportBody struct {
	Model               string         `json:"model"`
	Filters             map[string]any `json:"filters,omitempty"`
	Fields              []string       `json:"fields,omitempty"`
	IncludeCustomFields bool           `json:"include_custom_fields"`
	IncludeTags         bool           `json:"include_tags"`
	Format              Format         `json:"format"`
	ForceRefresh        bool           `json:"force_refresh,omitempty"`
	CheckCacheOnly      bool           `json:"check_cache_only,omitempty"`
	ClientCacheKey      string         `json:"client_cache_key,omitempty"`

	// Branch is absent from the export parameter table because it is not
	// TurboBulk's: the NetBox Branching plugin reads it from the same body.
	Branch string `json:"branch,omitempty"`
}

// Export writes NetBox data to a local JSONL or Parquet file.
//
// The server caches exports: when nothing has changed since the last identical
// export it answers immediately with the cached file instead of running a new
// job. A 304 Not Modified, which WithClientCacheKey can provoke, is reported
// through StatusCode rather than as an error.
func (c *Client) Export(ctx context.Context, model string, opts ...ExportOption) (*ExportResult, error) {
	r := newRequest()
	r.progress = c.progress
	// The server defaults these three on if absent; they are set explicitly so
	// that WithIncludeTags(false) and WithIncludeCustomFields(false) can turn
	// them off rather than being indistinguishable from omitting the option.
	r.exportBody.Model = model
	r.exportBody.Format = FormatJSONL
	r.exportBody.IncludeCustomFields = true
	r.exportBody.IncludeTags = true
	for _, o := range opts {
		o.applyExport(r)
	}
	r.operationLabel = "export " + model
	if err := r.validate(); err != nil {
		return nil, err
	}

	resp, err := c.postJSON(ctx, c.apiPath("export"), r.exportBody)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	// A 304 means the caller's cached copy is current. Not an error, and it
	// must be handled before checkResponse, which would otherwise turn any
	// non-2xx status into one.
	if resp.StatusCode == http.StatusNotModified {
		out := &ExportResult{}
		if err := decodeJSON(resp, out); err != nil {
			return nil, err
		}
		out.StatusCode = http.StatusNotModified
		out.Cached = true
		return out, nil
	}

	if err := c.checkResponse(resp); err != nil {
		return nil, err
	}

	var out ExportResult
	if err := decodeJSON(resp, &out); err != nil {
		return nil, err
	}
	out.StatusCode = resp.StatusCode

	// check_cache_only reports cache status without creating a job or
	// downloading anything, regardless of what the response otherwise looks
	// like.
	if r.exportBody.CheckCacheOnly {
		return &out, nil
	}

	// Cache hit: the file already exists server-side, so there is no job to
	// wait for.
	if resp.StatusCode == http.StatusOK && out.Cached {
		if out.DownloadURL != "" {
			path, err := c.downloadExportFile(ctx, out.DownloadURL, r.outputPath, r.exportBody.Format)
			if err != nil {
				return nil, err
			}
			out.Path = path
		}
		return &out, nil
	}

	if !r.wait {
		return &out, nil
	}
	if out.JobID == "" {
		return nil, &ValidationError{Msg: "turbobulk: no job_id in export response"}
	}

	job, err := c.waitForJob(ctx, out.JobID, r)
	if err != nil {
		return nil, err
	}

	result := &ExportResult{JobResult: *job, StatusCode: resp.StatusCode, Cached: false}
	path, err := c.downloadExportFile(ctx, c.exportDownloadURL(job), r.outputPath, r.exportBody.Format)
	if err != nil {
		return nil, err
	}
	result.Path = path
	return result, nil
}

// CheckExportCache reports whether a cached export exists for the given
// parameters without creating a job or downloading anything.
func (c *Client) CheckExportCache(ctx context.Context, model string, opts ...ExportOption) (*ExportResult, error) {
	return c.Export(ctx, model, append(opts, WithCheckCacheOnly(), WithNoWait())...)
}

// exportDownloadURL resolves where a finished export can be fetched from,
// preferring the top-level download_url, then data.file_url, then the
// constructed job download endpoint.
func (c *Client) exportDownloadURL(job *JobResult) string {
	if u := stringField(job.Raw, "download_url"); u != "" {
		return u
	}
	if job.Data != nil && job.Data.FileURL != "" {
		return job.Data.FileURL
	}
	return c.apiPath("jobs", job.JobID, "download")
}

// stringField reads a string-valued field out of a raw JSON field map,
// returning "" if the key is absent or its value is not a JSON string.
func stringField(raw map[string]json.RawMessage, key string) string {
	v, ok := raw[key]
	if !ok {
		return ""
	}
	var s string
	if err := json.Unmarshal(v, &s); err != nil {
		return ""
	}
	return s
}

// downloadExportFile fetches an export to disk and returns the path written.
//
// An export file may live on the NetBox host or in cloud storage, and the two
// need opposite treatment: NetBox requires the token, while a presigned storage
// URL rejects requests that carry an Authorization header, and a 401 or 403 from
// storage is about the URL rather than the credential. Which one applies is
// decided per request by getDownload, from the host the URL names.
//
// Redirects are followed manually rather than by http.Client, because the
// credential decision has to be retaken for the target: NetBox 3xx-ing to
// storage is the common case, and the client's own redirect policy would carry
// the Authorization header across. The body is streamed to disk rather than
// buffered in memory, since exports can be arbitrarily large.
func (c *Client) downloadExportFile(ctx context.Context, rawURL, outputPath string, format Format) (string, error) {
	if strings.HasPrefix(rawURL, "/") {
		rawURL = c.BaseURL + rawURL
	}

	resp, authenticated, err := c.getDownload(ctx, rawURL)
	if err != nil {
		return "", err
	}

	if isRedirect(resp.StatusCode) {
		location := resp.Header.Get("Location")
		_ = resp.Body.Close()
		if location == "" {
			return "", &HTTPError{StatusCode: resp.StatusCode, Status: resp.Status}
		}
		resp, authenticated, err = c.getDownload(ctx, resolveLocation(rawURL, location))
		if err != nil {
			return "", err
		}
	}
	defer func() { _ = resp.Body.Close() }()

	// A 403 from cloud storage means the presigned URL is expired or rejected,
	// not that the NetBox token is wrong — the token was never sent there. Using
	// checkResponse would report it as *AuthError with the token-format hint,
	// pointing at a credential that had nothing to do with the failure.
	check := c.checkResponse
	if !authenticated {
		check = checkUnauthenticatedResponse
	}
	if err := check(resp); err != nil {
		return "", err
	}

	dest := outputPath
	if dest == "" {
		suffix := ".jsonl.gz"
		if format == FormatParquet {
			suffix = ".parquet"
		}
		f, err := os.CreateTemp("", "turbobulk-export-*"+suffix)
		if err != nil {
			return "", &ConnectionError{Op: "create temp file", Err: err}
		}
		dest = f.Name()
		// Only the name was wanted; the empty file is reopened below, so there
		// is nothing buffered for this close to fail on.
		_ = f.Close()
	}

	f, err := os.Create(dest)
	if err != nil {
		return "", &ConnectionError{Op: "create " + dest, Err: err}
	}
	// Covers the error returns below, where the file is being abandoned and a
	// close error cannot change the outcome. The successful path closes
	// explicitly instead, and this second close is then a no-op.
	defer func() { _ = f.Close() }()

	if _, err := io.Copy(f, resp.Body); err != nil {
		return "", &ConnectionError{Op: "write " + dest, Err: err}
	}
	// Closing is what flushes the last write and reports a failure the copy
	// above could not see -- a full disk, or a network mount dropping out.
	// Ignoring it here would return the path to a truncated export as success.
	if err := f.Close(); err != nil {
		return "", &ConnectionError{Op: "write " + dest, Err: err}
	}
	return dest, nil
}

// getDownload issues a GET for an export file and reports whether it attached
// the NetBox credential, which it does only when rawURL names the NetBox host.
//
// The host is the only thing that can decide this. Following a redirect is not a
// reliable signal — NetBox can put a presigned URL directly in download_url or
// data.file_url, with no 3xx involved — and using it as one both sent the token
// to a third party and misreported that host's 401s and 403s as *AuthError.
//
// A URL that will not parse is treated as third-party, because the failure that
// matters is leaking the credential, not omitting it: an omitted token produces a
// 403 the caller can read, while a leaked one cannot be recalled.
func (c *Client) getDownload(ctx context.Context, rawURL string) (*http.Response, bool, error) {
	if !c.isNetBoxHost(rawURL) {
		// Deliberately built without c.newRequest and sent without
		// c.httpClient: no Authorization header must reach a presigned
		// cloud-storage URL, which would otherwise reject the request. The
		// transport (TLS config, proxy) is still reused so the download behaves
		// consistently with the rest of the client, which is why
		// WithInsecureSkipVerify reaches the storage provider too; see its doc
		// comment. Only the credential and the redirect policy are dropped.
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			return nil, false, &ConnectionError{Op: "build presigned request", Err: err}
		}
		resp, err := (&http.Client{Transport: c.httpClient.Transport}).Do(req)
		if err != nil {
			return nil, false, &ConnectionError{Op: "download from presigned URL", Err: err}
		}
		return resp, false, nil
	}

	req, err := c.newRequest(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, true, err
	}
	resp, err := c.do(req, "download "+rawURL)
	if err != nil {
		return nil, true, err
	}
	return resp, true, nil
}

// isNetBoxHost reports whether rawURL names the same host as BaseURL. Host
// comparison is case-insensitive because host names are ($GOROOT/src/net/url
// leaves case as written, and RFC 3986 §3.2.2 makes the host case-insensitive);
// it includes the port, since a different port is a different origin.
func (c *Client) isNetBoxHost(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	base, err := url.Parse(c.BaseURL)
	if err != nil {
		return false
	}
	return u.Host != "" && strings.EqualFold(u.Host, base.Host)
}

// resolveLocation interprets a redirect's Location relative to the URL that
// issued it, which is what http.Client does for the redirects it follows itself:
// `u, err := req.URL.Parse(loc)` at $GOROOT/src/net/http/client.go:650 (go1.26.5).
// A relative Location is legal — RFC 9110 §10.2.2 — and without this it would name
// no host, so it could neither be classified nor requested.
func resolveLocation(requestURL, location string) string {
	base, err := url.Parse(requestURL)
	if err != nil {
		return location
	}
	u, err := base.Parse(location)
	if err != nil {
		return location
	}
	return u.String()
}

// isRedirect reports whether code is an HTTP redirect status.
func isRedirect(code int) bool {
	switch code {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	default:
		return false
	}
}
