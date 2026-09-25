package turbobulk

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
)

// Export writes NetBox data to a local JSONL or Parquet file.
//
// The server caches exports: when nothing has changed since the last identical
// export it answers immediately with the cached file instead of running a new
// job. A 304 Not Modified, which WithClientCacheKey can provoke, is reported
// through StatusCode rather than as an error.
func (c *Client) Export(ctx context.Context, model string, opts ...ExportOption) (*ExportResult, error) {
	r := newRequest()
	r.progress = c.progress
	r.body["model"] = model
	r.body["format"] = "jsonl"
	r.body["include_custom_fields"] = true
	r.body["include_tags"] = true
	for _, o := range opts {
		o.applyExport(r)
	}
	r.operationLabel = "export " + model
	if err := r.validatePolling(); err != nil {
		return nil, err
	}

	format, _ := r.body["format"].(string)

	resp, err := c.postJSON(ctx, c.apiBase()+"/export/", r.body)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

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
	if v, _ := r.body["check_cache_only"].(bool); v {
		return &out, nil
	}

	// Cache hit: the file already exists server-side, so there is no job to
	// wait for.
	if resp.StatusCode == http.StatusOK && out.Cached {
		if out.DownloadURL != "" {
			path, err := c.downloadExportFile(ctx, out.DownloadURL, r.outputPath, format)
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
	path, err := c.downloadExportFile(ctx, c.exportDownloadURL(job), r.outputPath, format)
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
	return c.apiBase() + "/jobs/" + job.JobID + "/download/"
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
// Redirects are followed manually: cloud storage answers with a 3xx to a
// presigned URL that rejects requests carrying an Authorization header, so the
// second request is built from scratch — bypassing newRequest, which always
// sets one — and sent with a bare *http.Client rather than c.httpClient. That
// bare client still reuses c.httpClient.Transport, so WithInsecureSkipVerify
// reaches the storage provider as well as the NetBox host; see its doc comment.
// The body is streamed to disk rather than buffered in memory, since exports
// can be arbitrarily large.
func (c *Client) downloadExportFile(ctx context.Context, rawURL, outputPath, format string) (string, error) {
	if strings.HasPrefix(rawURL, "/") {
		rawURL = c.BaseURL + rawURL
	}

	req, err := c.newRequest(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", err
	}
	resp, err := c.do(req, "download "+rawURL)
	if err != nil {
		return "", err
	}

	check := c.checkResponse
	if isRedirect(resp.StatusCode) {
		location := resp.Header.Get("Location")
		resp.Body.Close()
		if location == "" {
			return "", &HTTPError{StatusCode: resp.StatusCode, Status: resp.Status}
		}

		bare, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
		if err != nil {
			return "", &ConnectionError{Op: "build presigned request", Err: err}
		}
		// Deliberately built without c.newRequest and sent without
		// c.httpClient: no Authorization header must reach a presigned
		// cloud-storage URL, which would otherwise reject the request. The
		// transport (TLS config, proxy) is still reused so the download
		// behaves consistently with the rest of the client; only the
		// credential and the client-level redirect policy are dropped.
		resp, err = (&http.Client{Transport: c.httpClient.Transport}).Do(bare)
		if err != nil {
			return "", &ConnectionError{Op: "download from presigned URL", Err: err}
		}
		check = checkPresignedResponse
	}
	defer resp.Body.Close()

	if err := check(resp); err != nil {
		return "", err
	}

	dest := outputPath
	if dest == "" {
		suffix := ".jsonl.gz"
		if format == "parquet" {
			suffix = ".parquet"
		}
		f, err := os.CreateTemp("", "turbobulk-export-*"+suffix)
		if err != nil {
			return "", &ConnectionError{Op: "create temp file", Err: err}
		}
		dest = f.Name()
		f.Close()
	}

	f, err := os.Create(dest)
	if err != nil {
		return "", &ConnectionError{Op: "create " + dest, Err: err}
	}
	defer f.Close()

	if _, err := io.Copy(f, resp.Body); err != nil {
		return "", &ConnectionError{Op: "write " + dest, Err: err}
	}
	return dest, nil
}

// checkPresignedResponse converts a non-2xx response from a presigned storage
// URL into *HTTPError, keeping the provider's body (for S3, an XML <Code> such
// as SignatureDoesNotMatch). It never returns *AuthError, unlike
// checkResponse: the NetBox token is not sent to this URL, so a 401 or 403
// here means the provider rejected the URL itself — expired after a slow poll
// or clock skew, for example — and no token change can fix it.
func checkPresignedResponse(resp *http.Response) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return &HTTPError{StatusCode: resp.StatusCode, Status: resp.Status, Body: body}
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
