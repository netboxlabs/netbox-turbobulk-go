package turbobulk

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// downloadChunkBytes is the copy buffer for export downloads. The default 32
// KiB makes a lot of syscalls for a multi-gigabyte table.
const downloadChunkBytes = 1 << 20

// maxDownloadHops bounds how far a download chases indirection — a redirect or
// a download_url envelope — so storage pointing back at itself fails rather
// than spinning.
const maxDownloadHops = 5

// maxEnvelopeBytes bounds how much of a download response is buffered while
// deciding whether it is an envelope rather than the export itself.
const maxEnvelopeBytes = 1 << 16

// downloadEnvelope is what TurboBulk returns from a download endpoint when the
// request asked for JSON: not the export, but a pointer to where it lives.
type downloadEnvelope struct {
	DownloadURL string `json:"download_url"`
}

// Download fetches an export file to disk and returns the path written. url is
// an [ExportResult.DownloadURL] or [Job.DownloadURL]; it may be relative to the
// NetBox base URL. An empty outputPath writes a temporary file.
//
// Cloud-backed instances answer the download endpoint with a redirect (or a
// JSON envelope) pointing at a presigned storage URL; that is followed without
// the NetBox token.
func (c *Client) Download(ctx context.Context, downloadURL, outputPath string) (string, error) {
	if downloadURL == "" {
		return "", errorf("download URL is required")
	}
	return c.downloadFile(ctx, downloadURL, outputPath, "", c.progress)
}

// DownloadJob downloads the export file of a completed export job. It is the
// second half of an Export with NoWait or NoDownload set.
func (c *Client) DownloadJob(ctx context.Context, job *Job, outputPath string) (string, error) {
	if job == nil || job.JobID == "" {
		return "", errorf("a job with a job ID is required")
	}
	if job.Status != JobCompleted {
		return "", errorf("job %s is %s, not completed; wait for it before downloading", job.JobID, job.Status)
	}
	return c.downloadFile(ctx, c.exportDownloadURL(job), outputPath, "", c.progress)
}

// downloadFile fetches an export file, streaming it to disk. format selects the
// temporary file's suffix when outputPath is empty; "" infers it.
func (c *Client) downloadFile(ctx context.Context, rawURL, outputPath string, format Format, progress ProgressFunc) (string, error) {
	// Downloads may legitimately point at a storage host, so only relative URLs
	// are joined to the base; fetchExport decides per hop whether the token goes.
	target := c.absolute(rawURL)
	progress.emit(Progress{Event: EventDownloading, Message: "Downloading export file...", URL: target})

	resp, err := c.fetchExport(ctx, target, progress)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()

	if format == "" {
		format = inferFormat(resp)
	}
	file, finalPath, writing, err := createExportFile(outputPath, format)
	if err != nil {
		return "", err
	}

	written, err := io.CopyBuffer(file, resp.Body, make([]byte, downloadChunkBytes))
	if err != nil {
		_ = file.Close()
		_ = os.Remove(writing)
		return "", &ConnectionError{Method: http.MethodGet, URL: target, Err: wrapErrorf(err, "writing export file %s", finalPath)}
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(writing)
		return "", wrapErrorf(err, "closing export file %s", finalPath)
	}
	if writing != finalPath {
		if err := os.Rename(writing, finalPath); err != nil {
			_ = os.Remove(writing)
			return "", wrapErrorf(err, "moving export into place at %s", finalPath)
		}
	}

	c.logger.Debug("downloaded turbobulk export", "path", finalPath, "bytes", written)
	progress.emit(Progress{Event: EventSaved, Message: "Saved to: " + finalPath, Path: finalPath})
	return finalPath, nil
}

// fetchExport resolves target to the response that actually carries the export
// bytes, and checks its status.
//
// TurboBulk answers a download endpoint in one of three ways. Local storage
// sends the file itself. Cloud storage sends a presigned URL — as a 302 when the
// request expressed no content preference, and as a 200 whose body is a
// {"download_url": ...} envelope when the request asked for JSON. Both forms are
// followed here, and neither with credentials: a presigned storage URL must
// never see the NetBox token.
func (c *Client) fetchExport(ctx context.Context, target string, progress ProgressFunc) (*http.Response, error) {
	for hop := 0; ; hop++ {
		// The token goes only to the NetBox host. The decision is taken per hop
		// from the URL itself rather than from "did we follow a redirect":
		// a job's download_url can name the presigned storage URL directly, and
		// storage can redirect back to NetBox (for example to ?stream=true).
		credentialed := c.ownHost(target)
		if hop > maxDownloadHops {
			return nil, errorf("downloading export: more than %d redirects, last was %s", maxDownloadHops, target)
		}

		resp, attempts, err := c.sendWithRetry(ctx, c.downloadTimeout, c.downloadClient, c.retry,
			func(attemptCtx context.Context) (*http.Request, error) {
				if !credentialed {
					req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, target, http.NoBody)
					if err != nil {
						return nil, wrapErrorf(err, "building storage request for %s", target)
					}
					req.Header.Set("User-Agent", c.userAgent)
					return req, nil
				}
				req, err := c.NewRequest(attemptCtx, http.MethodGet, target, http.NoBody)
				if err != nil {
					return nil, err
				}
				// NewRequest asks for JSON, which is right for the API but wrong
				// here: asked for JSON this endpoint returns an envelope naming
				// the presigned URL rather than redirecting to it. Expressing no
				// preference lets the server choose; both answers are handled.
				req.Header.Del("Accept")
				return req, nil
			})
		if err != nil {
			return nil, err
		}

		if location := redirectLocation(resp); location != "" {
			resolved, err := resp.Request.URL.Parse(location)
			_ = resp.Body.Close()
			if err != nil {
				return nil, wrapErrorf(err, "parsing redirect location %q", location)
			}
			target = resolved.String()
			progress.emit(Progress{Event: EventRedirect, Message: "Following redirect...", URL: target})
			continue
		}

		if credentialed {
			if err := c.checkResponse(resp.Request, resp, attempts); err != nil {
				_ = resp.Body.Close()
				return nil, err
			}
		} else if err := checkStorageResponse(resp, attempts); err != nil {
			_ = resp.Body.Close()
			return nil, err
		}

		envelopeURL, body, err := sniffDownloadEnvelope(resp)
		if err != nil {
			_ = resp.Body.Close()
			return nil, err
		}
		resp.Body = body
		if envelopeURL == "" {
			return resp, nil
		}

		resolved, err := resp.Request.URL.Parse(envelopeURL)
		_ = resp.Body.Close()
		if err != nil {
			return nil, wrapErrorf(err, "parsing download_url %q", envelopeURL)
		}
		target = resolved.String()
		progress.emit(Progress{Event: EventRedirect, Message: "Following download_url...", URL: target})
	}
}

// checkStorageResponse converts a non-2xx response from a presigned storage URL
// into an [APIError] carrying the provider's body (for S3, an XML <Code> such
// as SignatureDoesNotMatch). It never yields an [AuthenticationError]: the
// NetBox token was not sent, so a 403 here means the URL itself was rejected —
// usually expired after a slow poll — and no token change can fix it.
func checkStorageResponse(resp *http.Response, attempts int) error {
	if resp.StatusCode < 400 {
		return nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	return &APIError{
		StatusCode: resp.StatusCode,
		Method:     resp.Request.Method,
		URL:        resp.Request.URL.String(),
		Message:    "storage rejected the download URL",
		Body:       strings.TrimSpace(string(raw)),
		Attempts:   attempts,
	}
}

// sniffDownloadEnvelope decides whether a download response carries the export
// itself or the JSON envelope naming where the export really lives, returning
// the download URL in the latter case.
//
// Detection is on the body rather than Content-Type. The rule is narrow: the
// whole body must fit within maxEnvelopeBytes and parse as a single JSON object
// with a non-empty download_url. A gzipped export fails at its first byte; a
// multi-row JSONL export fails on trailing content; a single-row one carries no
// download_url. The returned body has whatever was consumed put back in front.
func sniffDownloadEnvelope(resp *http.Response) (string, io.ReadCloser, error) {
	peeked, err := io.ReadAll(io.LimitReader(resp.Body, maxEnvelopeBytes+1))
	if err != nil {
		return "", nil, &ConnectionError{Method: http.MethodGet, URL: resp.Request.URL.String(), Err: err}
	}
	rest := readCloser{Reader: io.MultiReader(bytes.NewReader(peeked), resp.Body), Closer: resp.Body}
	if len(peeked) > maxEnvelopeBytes {
		return "", rest, nil
	}
	var envelope downloadEnvelope
	if err := json.Unmarshal(peeked, &envelope); err != nil {
		// Not JSON, so not an envelope: the body is the file itself.
		return "", rest, nil //nolint:nilerr // a decode failure here is the expected non-envelope case
	}
	return envelope.DownloadURL, rest, nil
}

// readCloser reads from one place and closes another.
type readCloser struct {
	io.Reader
	io.Closer
}

func redirectLocation(resp *http.Response) string {
	switch resp.StatusCode {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return resp.Header.Get("Location")
	default:
		return ""
	}
}

// inferFormat guesses the file format from the response's Content-Disposition
// filename or URL path, defaulting to JSONL.
func inferFormat(resp *http.Response) Format {
	name := ""
	if _, params, err := mime.ParseMediaType(resp.Header.Get("Content-Disposition")); err == nil {
		name = params["filename"]
	}
	if name == "" && resp.Request != nil {
		name = path.Base(resp.Request.URL.Path)
	}
	if strings.HasSuffix(strings.ToLower(name), ".parquet") {
		return FormatParquet
	}
	return FormatJSONL
}

// createExportFile opens the destination for a download, returning the open
// file, the final path, and the path actually being written. For a
// caller-supplied destination those differ: bytes go to a sibling ".part" file
// renamed on success. Missing parent directories are created.
func createExportFile(outputPath string, format Format) (file *os.File, final, writing string, err error) {
	if outputPath != "" {
		if dir := filepath.Dir(outputPath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o750); err != nil {
				return nil, "", "", wrapErrorf(err, "creating directory for %s", outputPath)
			}
		}
		writing = outputPath + ".part"
		file, err := os.Create(writing)
		if err != nil {
			return nil, "", "", wrapErrorf(err, "creating export file %s", writing)
		}
		return file, outputPath, writing, nil
	}
	suffix := ".parquet"
	if format == FormatJSONL {
		suffix = ".jsonl.gz"
	}
	file, err = os.CreateTemp("", "turbobulk-export-*"+suffix)
	if err != nil {
		return nil, "", "", wrapErrorf(err, "creating temporary export file")
	}
	name := file.Name()
	return file, name, name, nil
}

// ownHost reports whether target is served by the configured NetBox host, i.e.
// whether the API token belongs on the request. Relative targets are NetBox's.
func (c *Client) ownHost(target string) bool {
	u, err := url.Parse(target)
	if err != nil {
		return false
	}
	if u.Host == "" && u.Scheme == "" {
		return true
	}
	base, err := url.Parse(c.baseURL)
	if err != nil {
		return false
	}
	// Scheme matters as much as host: an https base must not have its token
	// replayed to the same host over plain http.
	return strings.EqualFold(u.Scheme, base.Scheme) && strings.EqualFold(hostPort(u), hostPort(base))
}

// hostPort returns host:port with the scheme's default port made explicit, so
// "https://nb" and "https://nb:443" compare equal.
func hostPort(u *url.URL) string {
	host, port := u.Hostname(), u.Port()
	if port == "" {
		switch strings.ToLower(u.Scheme) {
		case "https":
			port = "443"
		case "http":
			port = "80"
		}
	}
	return host + ":" + port
}

// absolute joins a relative target to the NetBox base URL and leaves absolute
// URLs untouched.
func (c *Client) absolute(target string) string {
	if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") {
		return target
	}
	if !strings.HasPrefix(target, "/") {
		target = "/" + target
	}
	return c.baseURL + target
}
