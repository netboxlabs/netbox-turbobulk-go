package runner

import (
	"fmt"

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
