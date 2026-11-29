package turbobulk

import (
	"fmt"
	"io"
	"time"
)

// ProgressEvent identifies what a [Progress] update is reporting.
type ProgressEvent string

const (
	// EventSubmitted fires once a job has been accepted by the server.
	EventSubmitted ProgressEvent = "submitted"
	// EventStatusChange fires each time a polled job changes status.
	EventStatusChange ProgressEvent = "status_change"
	// EventCompleted fires once a job completes successfully.
	EventCompleted ProgressEvent = "completed"
	// EventCacheHit fires when an export was served from the server cache.
	EventCacheHit ProgressEvent = "cache_hit"
	// EventCacheMiss fires when an export had to create a new job.
	EventCacheMiss ProgressEvent = "cache_miss"
	// EventCacheCurrent fires on HTTP 304: the caller's file is current.
	EventCacheCurrent ProgressEvent = "cache_current"
	// EventCacheStatus fires for check-cache-only requests.
	EventCacheStatus ProgressEvent = "cache_status"
	// EventExportReady fires when the server reports where the export lives.
	EventExportReady ProgressEvent = "export_ready"
	// EventDownloading fires before an export file download starts.
	EventDownloading ProgressEvent = "downloading"
	// EventRedirect fires when a download is redirected to storage.
	EventRedirect ProgressEvent = "redirect"
	// EventSaved fires after a download has been written to disk.
	EventSaved ProgressEvent = "saved"
)

// Progress describes a single progress update. Message holds a preformatted,
// human-readable line equivalent to what the Python client prints when
// verbose=True; the other fields carry the same information structurally so a
// callback can drive a progress bar or metrics instead.
type Progress struct {
	Event     ProgressEvent
	Message   string
	Operation string
	Model     string
	JobID     string
	Status    JobStatus
	Elapsed   time.Duration
	// Job is the latest job document, when the event concerns a job.
	Job *Job
	// Path is the local file a download was written to (EventSaved).
	Path string
	// URL is the location being fetched or redirected to.
	URL string
	// RowCount is the number of rows reported, when known.
	RowCount int64
}

// ProgressFunc receives progress updates. A nil ProgressFunc is safe and
// discards updates, so the package is silent unless a callback is supplied.
type ProgressFunc func(Progress)

func (f ProgressFunc) emit(p Progress) {
	if f != nil {
		f(p)
	}
}

// LogProgress returns a [ProgressFunc] that writes each update's Message to w,
// reproducing the Python client's verbose output.
//
//	client.Load(ctx, turbobulk.LoadRequest{
//		Model:    "dcim.site",
//		DataPath: "sites.jsonl.gz",
//		Progress: turbobulk.LogProgress(os.Stdout),
//	})
func LogProgress(w io.Writer) ProgressFunc {
	return func(p Progress) {
		if p.Message != "" {
			_, _ = fmt.Fprintln(w, p.Message)
		}
	}
}
