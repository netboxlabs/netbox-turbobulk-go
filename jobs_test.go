package turbobulk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go/internal/testutil"
)

func TestJobStatusHitsCorrectPath(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"job_id":"abc-123","status":"completed"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.JobStatus(context.Background(), "abc-123")
	if err != nil {
		t.Fatalf("JobStatus: %v", err)
	}
	if p := srv.Last(t).Path; p != "/api/plugins/turbobulk/jobs/abc-123/" {
		t.Errorf("path = %q", p)
	}
	if got.Status != "completed" {
		t.Errorf("Status = %q", got.Status)
	}
}

func TestWaitForJobPollsUntilCompleted(t *testing.T) {
	var calls atomic.Int32
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
		case 2:
			w.Write([]byte(`{"job_id":"j1","status":"running"}`))
		default:
			w.Write([]byte(`{"job_id":"j1","status":"completed","duration_seconds":2.5,"data":{"rows_affected":42}}`))
		}
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.WaitForJob(context.Background(), "j1", WithPollInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("WaitForJob: %v", err)
	}
	if got.Status != "completed" {
		t.Errorf("Status = %q", got.Status)
	}
	if got.Data.RowsAffected != 42 {
		t.Errorf("RowsAffected = %d", got.Data.RowsAffected)
	}
	if calls.Load() < 3 {
		t.Errorf("polled %d times, want at least 3", calls.Load())
	}
}

func TestWaitForJobReportsProgressOnStatusChangeOnly(t *testing.T) {
	var calls atomic.Int32
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 4 {
			w.Write([]byte(`{"job_id":"j1","status":"running"}`))
			return
		}
		w.Write([]byte(`{"job_id":"j1","status":"completed"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	var seen []string
	_, err := c.WaitForJob(context.Background(), "j1",
		WithPollInterval(time.Millisecond),
		WithProgress(func(p Progress) { seen = append(seen, p.Status) }),
	)
	if err != nil {
		t.Fatalf("WaitForJob: %v", err)
	}
	// "running" is reported once despite three polls, then "completed".
	want := []string{"running", "completed"}
	if len(seen) != len(want) {
		t.Fatalf("progress statuses = %v, want %v", seen, want)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Errorf("progress[%d] = %q, want %q", i, seen[i], want[i])
		}
	}
}

// TestWaitForJobTerminalErrorStatuses covers the full three-tier message
// precedence (data.error.message, then the top-level error string, then
// "Unknown error") for both server spellings of a terminal failure status.
func TestWaitForJobTerminalErrorStatuses(t *testing.T) {
	for _, status := range []string{"errored", "failed"} {
		t.Run(status, func(t *testing.T) {
			t.Run("data_error_message_wins", func(t *testing.T) {
				body := fmt.Sprintf(`{"job_id":"j1","status":%q,"error":"top-level should be ignored","data":{"error":{"message":"FK violation"}}}`, status)
				jf := waitForJobFailure(t, body)
				if jf.Result == nil || jf.Result.JobID != "j1" {
					t.Error("JobFailedError did not carry the job result")
				}
				if !strings.Contains(jf.Error(), "FK violation") {
					t.Errorf("error = %q, want the data.error.message text", jf.Error())
				}
				if strings.Contains(jf.Error(), "top-level should be ignored") {
					t.Errorf("error = %q, data.error.message should take precedence over the top-level error", jf.Error())
				}
			})

			t.Run("falls_back_to_top_level_error", func(t *testing.T) {
				body := fmt.Sprintf(`{"job_id":"j1","status":%q,"error":"top-level boom"}`, status)
				jf := waitForJobFailure(t, body)
				if !strings.Contains(jf.Error(), "top-level boom") {
					t.Errorf("error = %q, want the top-level error string", jf.Error())
				}
				if strings.Contains(jf.Error(), "Unknown error") {
					t.Errorf("error = %q, should not fall back to \"Unknown error\" when a top-level error string is present", jf.Error())
				}
			})

			t.Run("falls_back_to_unknown_error", func(t *testing.T) {
				body := fmt.Sprintf(`{"job_id":"j1","status":%q}`, status)
				jf := waitForJobFailure(t, body)
				if !strings.Contains(jf.Error(), "Unknown error") {
					t.Errorf("error = %q, want \"Unknown error\"", jf.Error())
				}
			})
		})
	}
}

// waitForJobFailure spins up a test server that returns body for every
// request, calls WaitForJob, and asserts the result is a *JobFailedError.
func waitForJobFailure(t *testing.T, body string) *JobFailedError {
	t.Helper()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(body))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.WaitForJob(context.Background(), "j1", WithPollInterval(time.Millisecond))
	var jf *JobFailedError
	if !errors.As(err, &jf) {
		t.Fatalf("error is %T, want *JobFailedError: %v", err, err)
	}
	return jf
}

func TestWaitForJobRespectsPollTimeout(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"job_id":"j1","status":"running"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.WaitForJob(context.Background(), "j1",
		WithPollInterval(time.Millisecond),
		WithPollTimeout(20*time.Millisecond),
	)
	if err == nil {
		t.Fatal("WaitForJob returned nil, want a timeout error")
	}
	if !errors.Is(err, ErrTurboBulk) {
		t.Errorf("error does not unwrap to ErrTurboBulk: %v", err)
	}
	if !strings.Contains(err.Error(), "timed out") {
		t.Errorf("error = %q, want it to mention a timeout", err)
	}
}

func TestWaitForJobRespectsContextCancellation(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"job_id":"j1","status":"running"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err := c.WaitForJob(ctx, "j1", WithPollInterval(time.Millisecond), WithPollTimeout(time.Hour))
	if err == nil {
		t.Fatal("WaitForJob returned nil, want a cancellation error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error does not unwrap to context.DeadlineExceeded: %v", err)
	}
}

func TestLogProgressOutputFormat(t *testing.T) {
	var buf bytes.Buffer
	fn := LogProgress(&buf)

	fn(Progress{Operation: "insert dcim.site", Status: "running", Elapsed: 12300 * time.Millisecond})

	dur := 14.5
	fn(Progress{
		Operation: "insert dcim.site",
		Status:    "completed",
		Elapsed:   14500 * time.Millisecond,
		Result: &JobResult{
			Status:          "completed",
			DurationSeconds: &dur,
			Data:            &JobData{RowsAffected: 1000},
		},
	})

	got := buf.String()
	for _, want := range []string{
		"[12.3s] insert dcim.site: running\n",
		"Completed: 1000 rows in 14.5s\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output = %q, missing %q", got, want)
		}
	}
}
