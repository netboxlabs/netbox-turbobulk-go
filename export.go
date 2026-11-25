package turbobulk

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// ExportRequest describes a bulk export.
type ExportRequest struct {
	// Model is the model identifier, e.g. "dcim.device". Required.
	Model string
	// Filters are Django-style filter parameters, e.g. {"site_id": 1,
	// "status": "active", "name__startswith": "edge-"}.
	Filters map[string]any
	// Fields limits the exported columns. Empty exports all columns.
	Fields []string
	// IncludeCustomFields includes the custom_field_data column. Server
	// default: true.
	IncludeCustomFields *bool
	// IncludeTags includes the _tags column. Server default: true.
	IncludeTags *bool
	// Format defaults to [FormatJSONL] (gzipped JSON Lines).
	Format Format
	// Branch exports from a NetBox Branching branch. Branch exports read the
	// branch schema and bypass the export cache.
	Branch string

	// ForceRefresh bypasses the server cache and regenerates the export.
	ForceRefresh bool
	// CheckCacheOnly reports cache status without creating a job on a miss.
	CheckCacheOnly bool
	// ClientCacheKey and ClientCacheVersion identify an export the caller
	// already holds, from an earlier [ExportResult]. When both still match the
	// server's current build, the server answers 304 and nothing is
	// downloaded. On servers that report cache versions a key sent without its
	// version never earns a 304 (the cached file is served again instead).
	ClientCacheKey     string
	ClientCacheVersion string

	// OutputPath is where the downloaded file is written. Empty writes to a
	// temporary file whose path is reported in [ExportResult.Path]. The file is
	// written to a sibling ".part" path and renamed into place on success, so
	// an interrupted download never leaves a truncated file at OutputPath.
	OutputPath string
	// NoDownload skips downloading the export file, leaving
	// [ExportResult.DownloadURL] for the caller to fetch (see [Client.Download]).
	NoDownload bool

	// NoWait returns as soon as the job is submitted, without polling.
	NoWait bool
	// PollInterval is the nominal delay between status polls.
	PollInterval time.Duration
	// Timeout bounds the wait for completion.
	Timeout time.Duration
	// Progress receives status updates.
	Progress ProgressFunc
}

// ExportResult is the outcome of an export.
type ExportResult struct {
	// StatusCode is the HTTP status of the export submission: 200 for a cache
	// hit, 202 for a new job, 304 when the caller's copy is current.
	StatusCode int
	// Cached reports whether the data came from the server's export cache.
	Cached bool
	// NotModified is true when the server answered 304 because ClientCacheKey
	// and ClientCacheVersion were still current. Nothing was downloaded.
	NotModified bool

	// CacheKey and CacheVersion identify the server-side build this result
	// corresponds to. Store them with the file and pass them back as
	// ClientCacheKey / ClientCacheVersion to skip a re-download. They are
	// empty when the server did not cache the export (branch exports, cache
	// disabled, or a cache-store failure). On a 304 they echo the request.
	CacheKey     string
	CacheVersion string
	// CacheStored reports, for a job-backed export, whether the server stored
	// the build in its cache. nil when the server did not say.
	CacheStored *bool
	// CacheCreatedAt is when the cached build was created (cache hits only).
	CacheCreatedAt *time.Time

	// DownloadURL is where the export file can be fetched.
	DownloadURL   string
	FileSizeBytes int64
	// RowCount is the number of rows exported. RowCountReported distinguishes
	// "zero rows" from "not reported".
	RowCount         int64
	RowCountReported bool
	// DataChanged is reported for cache checks that missed.
	DataChanged bool
	Message     string
	Model       string
	JobID       string
	Status      JobStatus

	// Path is the local file the export was written to, empty when nothing was
	// downloaded.
	Path string
	// Job is the completed export job, nil for cache hits, cache checks and 304s.
	Job *Job

	// Raw is the undecoded export response.
	Raw json.RawMessage
}

// exportResponse mirrors the JSON body of an export submission.
type exportResponse struct {
	Cached         *bool      `json:"cached"`
	CacheKey       string     `json:"cache_key"`
	CacheVersion   string     `json:"cache_version"`
	CacheCreatedAt *time.Time `json:"cache_created_at"`
	DownloadURL    string     `json:"download_url"`
	FileSizeBytes  int64      `json:"file_size_bytes"`
	RowCount       *int64     `json:"row_count"`
	DataChanged    bool       `json:"data_changed"`
	Message        string     `json:"message"`
	Model          string     `json:"model"`
	JobID          string     `json:"job_id"`
	Status         JobStatus  `json:"status"`
}

// Export exports data from NetBox to a JSONL or Parquet file.
//
// The server caches exports: when the underlying data has not changed since the
// last identical export, the cached file is returned immediately instead of
// running a new job. Unless NoDownload is set, the file is downloaded and its
// location reported in [ExportResult.Path].
func (c *Client) Export(ctx context.Context, req ExportRequest) (*ExportResult, error) {
	if req.Model == "" {
		return nil, errorf("model is required")
	}
	format := req.Format
	if format == "" {
		format = FormatJSONL
	}
	if format != FormatJSONL && format != FormatParquet {
		return nil, errorf("invalid export format %q: use FormatJSONL or FormatParquet", format)
	}
	if err := validateWait(req.NoWait, req.PollInterval); err != nil {
		return nil, err
	}
	progress := c.progressFor(req.Progress)

	payload := map[string]any{
		"model":  req.Model,
		"format": string(format),
	}
	if req.IncludeCustomFields != nil {
		payload["include_custom_fields"] = *req.IncludeCustomFields
	}
	if req.IncludeTags != nil {
		payload["include_tags"] = *req.IncludeTags
	}
	if len(req.Filters) > 0 {
		payload["filters"] = req.Filters
	}
	if len(req.Fields) > 0 {
		payload["fields"] = req.Fields
	}
	if req.ForceRefresh {
		payload["force_refresh"] = true
	}
	if req.CheckCacheOnly {
		payload["check_cache_only"] = true
	}
	if req.ClientCacheKey != "" {
		payload["client_cache_key"] = req.ClientCacheKey
	}
	if req.ClientCacheVersion != "" {
		payload["client_cache_version"] = req.ClientCacheVersion
	}
	if req.Branch != "" {
		payload["branch"] = req.Branch
	}

	target := c.apiBase + "/export/"
	status, body, err := c.postJSON(ctx, target, payload)
	if err != nil {
		return nil, err
	}

	var decoded exportResponse
	if len(body) > 0 && status != http.StatusNotModified {
		if err := decodeJSON(body, target, &decoded); err != nil {
			return nil, err
		}
	}

	result := &ExportResult{
		StatusCode:       status,
		Cached:           decoded.Cached != nil && *decoded.Cached,
		CacheKey:         decoded.CacheKey,
		CacheVersion:     decoded.CacheVersion,
		CacheCreatedAt:   decoded.CacheCreatedAt,
		DownloadURL:      decoded.DownloadURL,
		FileSizeBytes:    decoded.FileSizeBytes,
		RowCount:         derefInt64(decoded.RowCount),
		RowCountReported: decoded.RowCount != nil,
		DataChanged:      decoded.DataChanged,
		Message:          decoded.Message,
		Model:            decoded.Model,
		JobID:            decoded.JobID,
		Status:           decoded.Status,
		Raw:              body,
	}
	if result.Model == "" {
		result.Model = req.Model
	}

	// 304: the caller's file is still current. Echo what the caller holds so
	// the result can be stored like any other.
	if status == http.StatusNotModified {
		result.NotModified = true
		result.Cached = true
		result.CacheKey = req.ClientCacheKey
		result.CacheVersion = req.ClientCacheVersion
		progress.emit(Progress{Event: EventCacheCurrent, Message: "Cache current: client file is up to date", Model: req.Model})
		return result, nil
	}

	// Cache checks never create a job.
	if req.CheckCacheOnly {
		message := "Cache invalid or missing: " + req.Model
		if result.Cached {
			message = "Cache valid: " + req.Model
		}
		progress.emit(Progress{Event: EventCacheStatus, Message: message, Model: req.Model})
		return result, nil
	}

	// 200 with cached=true: the export already exists server-side.
	if status == http.StatusOK && result.Cached {
		progress.emit(Progress{
			Event:    EventCacheHit,
			Message:  fmt.Sprintf("Cache hit: %s rows", formatCount(result.RowCount, result.RowCountReported)),
			Model:    req.Model,
			RowCount: result.RowCount,
		})
		if result.DownloadURL != "" && !req.NoDownload {
			path, err := c.downloadFile(ctx, result.DownloadURL, req.OutputPath, format, progress)
			if err != nil {
				return nil, err
			}
			result.Path = path
		}
		return result, nil
	}

	// 202: a job was created.
	if result.JobID == "" {
		return nil, errorf("export %s: the server accepted the request but returned no job_id", req.Model)
	}
	progress.emit(Progress{
		Event:   EventCacheMiss,
		Message: "Cache miss: creating new export job",
		Model:   req.Model,
		JobID:   result.JobID,
	})
	if req.NoWait {
		return result, nil
	}

	job, err := c.WaitForJob(ctx, result.JobID, WaitOptions{
		PollInterval: req.PollInterval,
		Timeout:      req.Timeout,
		Progress:     req.Progress,
		Operation:    "export " + req.Model,
	})
	if err != nil {
		return nil, err
	}
	c.applyExportJob(result, job)

	progress.emit(Progress{
		Event:   EventExportReady,
		Message: "Export file at: " + firstNonEmpty(job.filePath(), result.DownloadURL),
		Model:   req.Model,
		JobID:   result.JobID,
		Job:     job,
		URL:     result.DownloadURL,
	})

	if req.NoDownload {
		return result, nil
	}
	path, err := c.downloadFile(ctx, result.DownloadURL, req.OutputPath, format, progress)
	if err != nil {
		return nil, err
	}
	result.Path = path
	return result, nil
}

// applyExportJob fills an ExportResult from a completed export job.
func (c *Client) applyExportJob(result *ExportResult, job *Job) {
	result.Job = job
	result.Cached = false
	result.Status = job.Status
	result.DownloadURL = c.exportDownloadURL(job)
	if job.Data == nil {
		return
	}
	if rows, reported := job.Data.exportedRows(); reported {
		result.RowCount, result.RowCountReported = rows, true
	}
	if job.Data.FileSizeBytes > 0 {
		result.FileSizeBytes = job.Data.FileSizeBytes
	}
	// The submission response carries no cache key; the finished job reports
	// the stored build's key and version when the server cached it.
	result.CacheStored = job.Data.CacheStored
	if job.Data.CacheKey != "" {
		result.CacheKey = job.Data.CacheKey
	}
	if job.Data.CacheVersion != "" {
		result.CacheVersion = job.Data.CacheVersion
	}
}

// exportDownloadURL resolves where a finished export can be fetched from,
// preferring the top-level download_url, then the legacy data.file_url, then
// the job download endpoint.
func (c *Client) exportDownloadURL(job *Job) string {
	if job.DownloadURL != "" {
		return job.DownloadURL
	}
	if job.Data != nil && job.Data.FileURL != "" {
		return job.Data.FileURL
	}
	return c.apiBase + "/jobs/" + url.PathEscape(job.JobID) + "/download/"
}

// exportedRows returns an export job's row count, tolerating the field names
// the API has used over time.
func (d *JobData) exportedRows() (int64, bool) {
	if d == nil {
		return 0, false
	}
	for _, name := range []string{"rows_exported", "row_count", "rows_affected"} {
		if value, ok := d.Int(name); ok {
			return value, true
		}
	}
	return 0, false
}

func (j *Job) filePath() string {
	if j == nil || j.Data == nil {
		return ""
	}
	return j.Data.FilePath
}

// CheckExportCache reports whether a cached export exists for the given
// parameters without creating a job on a miss or downloading anything.
//
// With ClientCacheKey and ClientCacheVersion set, a result with NotModified true
// means the copy you hold is current.
func (c *Client) CheckExportCache(ctx context.Context, req ExportRequest) (*ExportResult, error) {
	req.CheckCacheOnly = true
	req.NoWait = true
	req.NoDownload = true
	return c.Export(ctx, req)
}

func derefInt64(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func formatCount(n int64, reported bool) string {
	if !reported {
		return "N/A"
	}
	return formatInt(n)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func formatInt(n int64) string { return strconv.FormatInt(n, 10) }
