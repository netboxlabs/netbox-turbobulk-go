package runner

import (
	"fmt"
	"strconv"

	"github.com/netboxlabs/netbox-turbobulk-go"
)

// Duration formats a job's server-reported duration in seconds, or "N/A" if
// the server did not report one.
func Duration(r *turbobulk.JobResult) string {
	if r.DurationSeconds == nil {
		return "N/A"
	}
	return fmt.Sprintf("%g", *r.DurationSeconds)
}

// Data returns r's data payload, or a zero JobData when the job result carries
// none, so a count read from it defaults to 0 the way the Python examples'
// result.get('data', {}).get(key, 0) did.
func Data(r *turbobulk.JobResult) turbobulk.JobData {
	if r.Data == nil {
		return turbobulk.JobData{}
	}
	return *r.Data
}

// Count formats n, a count read from r's data payload, or returns "N/A" when
// r carries no data payload, matching the Python examples'
// result.get('data', {}).get(key, 'N/A') fallback.
func Count(r *turbobulk.JobResult, n int) string {
	if r.Data == nil {
		return "N/A"
	}
	return strconv.Itoa(n)
}
