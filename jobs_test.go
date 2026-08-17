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
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"job_id":"abc-123","status":"completed"}`))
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
	t.Parallel()
	var calls atomic.Int32
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
		case 2:
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"running"}`))
		default:
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"completed","duration_seconds":2.5,"data":{"rows_affected":42}}`))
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
	t.Parallel()
	var calls atomic.Int32
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 4 {
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"running"}`))
			return
		}
		_, _ = w.Write([]byte(`{"job_id":"j1","status":"completed"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	var seen []Status
	_, err := c.WaitForJob(context.Background(), "j1",
		WithPollInterval(time.Millisecond),
		WithProgress(func(p Progress) { seen = append(seen, p.Status) }),
	)
	if err != nil {
		t.Fatalf("WaitForJob: %v", err)
	}
	// "running" is reported once despite three polls, then "completed".
	want := []Status{StatusRunning, StatusCompleted}
	if len(seen) != len(want) {
		t.Fatalf("progress statuses = %v, want %v", seen, want)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Errorf("progress[%d] = %q, want %q", i, seen[i], want[i])
		}
	}
}

// TestWaitForJobProgressResultOnlyOnTerminalEvent pins Progress.Result to the
// terminal event, so a callback can treat a non-nil Result as final. Both
// successful and failed terminal states carry it.
func TestWaitForJobProgressResultOnlyOnTerminalEvent(t *testing.T) {
	for _, terminal := range []Status{StatusCompleted, StatusErrored, StatusFailed} {
		t.Run(string(terminal), func(t *testing.T) {
			var calls atomic.Int32
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				switch calls.Add(1) {
				case 1:
					_, _ = w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
				case 2:
					_, _ = w.Write([]byte(`{"job_id":"j1","status":"running"}`))
				default:
					_, _ = fmt.Fprintf(w, `{"job_id":"j1","status":%q}`, terminal)
				}
			})
			c := mustClient(t, srv.URL, "nbt_k.v")

			var events []Progress
			// The error is not the subject: the errored and failed cases end
			// in a *JobFailedError by design, and only the events are checked.
			_, _ = c.WaitForJob(context.Background(), "j1",
				WithPollInterval(time.Millisecond),
				WithProgress(func(p Progress) { events = append(events, p) }),
			)

			if len(events) != 3 {
				t.Fatalf("got %d progress events, want 3", len(events))
			}
			for _, p := range events[:2] {
				if p.Result != nil {
					t.Errorf("%s event has Result set, want nil on non-terminal events", p.Status)
				}
			}
			last := events[2]
			if last.Result == nil || last.Result.Status != terminal {
				t.Errorf("terminal event Result = %+v, want the %s job result", last.Result, terminal)
			}
		})
	}
}

// TestWaitForJobTerminalErrorStatuses covers the full three-tier message
// precedence (data.error.message, then the top-level error string, then
// "unknown error") for both server spellings of a terminal failure status.
func TestWaitForJobTerminalErrorStatuses(t *testing.T) {
	t.Parallel()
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
				if strings.Contains(jf.Error(), "unknown error") {
					t.Errorf("error = %q, should not fall back to \"unknown error\" when a top-level error string is present", jf.Error())
				}
			})

			t.Run("falls_back_to_unknown_error", func(t *testing.T) {
				body := fmt.Sprintf(`{"job_id":"j1","status":%q}`, status)
				jf := waitForJobFailure(t, body)
				if !strings.Contains(jf.Error(), "unknown error") {
					t.Errorf("error = %q, want \"unknown error\"", jf.Error())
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
		_, _ = w.Write([]byte(body))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.WaitForJob(context.Background(), "j1", WithPollInterval(time.Millisecond))
	var jf *JobFailedError
	if !errors.As(err, &jf) {
		t.Fatalf("error is %T, want *JobFailedError: %v", err, err)
	}
	return jf
}

// TestWaitForJobPropagatesAMidPollServerError covers a poll failing for a reason
// that is neither deadline: the job was running, then the server answered 500.
//
// The distinction matters because the poll loop now reports why polling ended
// whenever a status request fails, so that a request cut short by the poll
// timeout is described as a timeout rather than as a transport error. A genuine
// server failure must fall through that check untouched instead of being
// relabelled as a timeout.
func TestWaitForJobPropagatesAMidPollServerError(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"running"}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"detail":"database is on fire"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.WaitForJob(context.Background(), "j1",
		WithPollInterval(time.Millisecond),
		WithPollTimeout(time.Hour),
		// Without this the 500 is retried for the default grace window.
		WithPollFailureGrace(0),
	)

	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("error is %T, want *HTTPError: %v", err, err)
	}
	if httpErr.StatusCode != http.StatusInternalServerError {
		t.Errorf("StatusCode = %d, want 500", httpErr.StatusCode)
	}
	if !strings.Contains(err.Error(), "database is on fire") {
		t.Errorf("error = %q, want the server's explanation", err)
	}
	// Must not be dressed up as a timeout: the hour had barely started.
	if strings.Contains(err.Error(), "timed out") {
		t.Errorf("error = %q, a server error was reported as a timeout", err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error = %q, a server error unwraps to DeadlineExceeded", err)
	}
}

func TestWaitForJobRespectsPollTimeout(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"job_id":"j1","status":"running"}`))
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

// TestWaitForJobPollTimeoutBoundsAHungStatusRead checks that the poll timeout
// still ends the wait when a status read never gets a response. The deadline
// check between polls cannot see this case, so the read itself must be bounded.
func TestWaitForJobPollTimeoutBoundsAHungStatusRead(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	done := make(chan error, 1)
	go func() {
		_, err := c.WaitForJob(context.Background(), "j1",
			WithPollInterval(time.Millisecond),
			WithPollTimeout(50*time.Millisecond),
			WithPollFailureGrace(0),
		)
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("WaitForJob returned nil, want a timeout error")
		}
		if !strings.Contains(err.Error(), "timed out") {
			t.Errorf("error = %q, want it to mention a timeout", err)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("error does not unwrap to context.DeadlineExceeded: %v", err)
		}
	case <-time.After(5 * time.Second):
		// Unblock the handler first, or the server's cleanup waits on it
		// forever and the test hangs instead of failing.
		srv.CloseClientConnections()
		t.Fatal("WaitForJob still blocked on a status read long after the poll timeout")
	}
}

func TestWaitForJobRespectsContextCancellation(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"job_id":"j1","status":"running"}`))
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
	t.Parallel()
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

// TestWaitForJobPollsThroughTransientFailures covers each status-read failure
// the poll loop is expected to tolerate: a 5xx, a 429, and the 404 a job can
// return in the window between submission and becoming readable.
func TestWaitForJobPollsThroughTransientFailures(t *testing.T) {
	for _, code := range []int{
		http.StatusNotFound,
		http.StatusTooManyRequests,
		http.StatusServiceUnavailable,
		http.StatusInternalServerError,
	} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var calls atomic.Int32
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) < 3 {
					w.WriteHeader(code)
					return
				}
				_, _ = w.Write([]byte(`{"job_id":"j1","status":"completed"}`))
			})
			c := mustClient(t, srv.URL, "nbt_k.v")

			got, err := c.WaitForJob(context.Background(), "j1",
				WithPollInterval(time.Millisecond),
				WithPollFailureGrace(time.Minute),
			)
			if err != nil {
				t.Fatalf("WaitForJob: %v", err)
			}
			if got.Status != "completed" {
				t.Errorf("Status = %q", got.Status)
			}
			if calls.Load() != 3 {
				t.Errorf("polled %d times, want 3", calls.Load())
			}
		})
	}
}

func TestWaitForJobGivesUpAfterFailureGrace(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.WaitForJob(context.Background(), "j1",
		WithPollInterval(time.Millisecond),
		WithPollFailureGrace(20*time.Millisecond),
		WithPollTimeout(time.Hour),
	)
	if err == nil {
		t.Fatal("WaitForJob returned nil, want a give-up error")
	}
	if !strings.Contains(err.Error(), "unreadable") {
		t.Errorf("error = %q, want it to report the status as unreadable", err)
	}
	// The last transient failure stays reachable, so a caller can tell a
	// bad gateway from a dropped connection.
	var he *HTTPError
	if !errors.As(err, &he) {
		t.Fatalf("error does not unwrap to *HTTPError: %v", err)
	}
	if he.StatusCode != http.StatusBadGateway {
		t.Errorf("StatusCode = %d, want %d", he.StatusCode, http.StatusBadGateway)
	}
}

// TestWaitForJobFailureGraceIsConsecutive checks that the grace window is
// measured per run of failures, not over the job's lifetime: two runs that
// each fit inside the window are tolerated even though together they exceed
// it. Failures are delayed server-side so the elapsed times are real.
func TestWaitForJobFailureGraceIsConsecutive(t *testing.T) {
	const failDelay = 40 * time.Millisecond
	var calls atomic.Int32
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		// Two failures, a success that resets the window, two more
		// failures, then completion.
		switch calls.Add(1) {
		case 1, 2, 4, 5:
			time.Sleep(failDelay)
			w.WriteHeader(http.StatusServiceUnavailable)
		case 3:
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"running"}`))
		default:
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"completed"}`))
		}
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	// The window is stamped after the first failing response, so it spans
	// one failDelay within a run and three across the whole job. A grace
	// between those two is tolerant only if the success resets it.
	got, err := c.WaitForJob(context.Background(), "j1",
		WithPollInterval(time.Millisecond),
		WithPollFailureGrace(70*time.Millisecond),
		WithPollTimeout(time.Hour),
	)
	if err != nil {
		t.Fatalf("WaitForJob: %v (the successful read should have reset the grace window)", err)
	}
	if got.Status != "completed" {
		t.Errorf("Status = %q", got.Status)
	}
}

func TestWaitForJobZeroFailureGraceIsFatalOnFirstFailure(t *testing.T) {
	var calls atomic.Int32
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.WaitForJob(context.Background(), "j1",
		WithPollInterval(time.Millisecond),
		WithPollFailureGrace(0),
	)
	if err == nil {
		t.Fatal("WaitForJob returned nil, want the first failure to be fatal")
	}
	if calls.Load() != 1 {
		t.Errorf("polled %d times, want 1", calls.Load())
	}
}

// TestWaitForJobFailsFastOnPermanentStatusErrors covers the failures that a
// retry cannot resolve. Each must surface its own error type after a single
// poll rather than being retried until the grace window closes.
func TestWaitForJobFailsFastOnPermanentStatusErrors(t *testing.T) {
	cases := []struct {
		name   string
		handle http.HandlerFunc
		assert func(*testing.T, error)
	}{
		{
			name: "unauthorized",
			handle: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
			},
			assert: func(t *testing.T, err error) {
				var ae *AuthError
				if !errors.As(err, &ae) {
					t.Fatalf("error is %T, want *AuthError: %v", err, err)
				}
			},
		},
		{
			name: "client_error",
			handle: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
			},
			assert: func(t *testing.T, err error) {
				var he *HTTPError
				if !errors.As(err, &he) {
					t.Fatalf("error is %T, want *HTTPError: %v", err, err)
				}
				if he.StatusCode != http.StatusBadRequest {
					t.Errorf("StatusCode = %d, want 400", he.StatusCode)
				}
			},
		},
		{
			name: "undecodable_body",
			handle: func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`not json`))
			},
			assert: func(t *testing.T, err error) {
				var ve *ValidationError
				if !errors.As(err, &ve) {
					t.Fatalf("error is %T, want *ValidationError: %v", err, err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				tc.handle(w, r)
			})
			c := mustClient(t, srv.URL, "nbt_k.v")

			_, err := c.WaitForJob(context.Background(), "j1",
				WithPollInterval(time.Millisecond),
				WithPollFailureGrace(time.Hour),
				WithPollTimeout(time.Hour),
			)
			if err == nil {
				t.Fatal("WaitForJob returned nil, want an error")
			}
			tc.assert(t, err)
			if calls.Load() != 1 {
				t.Errorf("polled %d times, want 1 (the failure is not retryable)", calls.Load())
			}
		})
	}
}

// TestWaitForJobCancellationBeatsFailureGrace checks that cancellation ends a
// run of failing status reads instead of being absorbed by the grace window,
// which here is long enough to outlast the test many times over.
func TestWaitForJobCancellationBeatsFailureGrace(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err := c.WaitForJob(ctx, "j1",
		WithPollInterval(time.Millisecond),
		WithPollFailureGrace(time.Hour),
		WithPollTimeout(time.Hour),
	)
	if err == nil {
		t.Fatal("WaitForJob returned nil, want a cancellation error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error does not unwrap to context.DeadlineExceeded: %v", err)
	}
}

func TestNewRequestDefaultsFailureGrace(t *testing.T) {
	if got := newRequest().pollFailureGrace; got != defaultPollFailureGrace {
		t.Errorf("pollFailureGrace = %v, want %v", got, defaultPollFailureGrace)
	}
}

// A non-positive poll interval used to panic inside time.NewTicker, and a
// non-positive poll timeout set the deadline at the start, so the job was
// never read. Both are now rejected before any request is sent: for Load,
// Delete, and Export that means no job is submitted and then abandoned.
func TestNonPositivePollSettingsAreRejectedBeforeAnyRequest(t *testing.T) {
	settings := []struct {
		name string
		opt  PollOption
	}{
		{"zero interval", WithPollInterval(0)},
		{"negative interval", WithPollInterval(-time.Second)},
		{"zero timeout", WithPollTimeout(0)},
		{"negative timeout", WithPollTimeout(-time.Second)},
	}
	calls := []struct {
		name string
		call func(c *Client, path string, opt PollOption) error
	}{
		{"WaitForJob", func(c *Client, _ string, opt PollOption) error {
			_, err := c.WaitForJob(context.Background(), "job-1", opt)
			return err
		}},
		{"Load", func(c *Client, path string, opt PollOption) error {
			_, err := c.Load(context.Background(), "dcim.site", path, opt)
			return err
		}},
		{"Delete", func(c *Client, path string, opt PollOption) error {
			_, err := c.Delete(context.Background(), "dcim.site", path, opt)
			return err
		}},
		{"Export", func(c *Client, _ string, opt PollOption) error {
			_, err := c.Export(context.Background(), "dcim.site", opt)
			return err
		}},
	}
	for _, call := range calls {
		for _, s := range settings {
			t.Run(call.name+"/"+s.name, func(t *testing.T) {
				srv, c := jobServer(t)
				path := writeTempData(t, "d.jsonl", "{}\n")

				err := call.call(c, path, s.opt)
				if err == nil {
					t.Fatal("call succeeded with a non-positive poll setting")
				}
				var verr *ValidationError
				if !errors.As(err, &verr) {
					t.Errorf("error is %T, want *ValidationError: %v", err, err)
				}
				if n := len(srv.Requests()); n != 0 {
					t.Errorf("made %d requests, want 0: the setting must be rejected before submitting", n)
				}
			})
		}
	}
}

// WithNoWait never polls, so the poll settings are unused and must not fail
// the call.
func TestNonPositivePollSettingsIgnoredWithNoWait(t *testing.T) {
	_, c := jobServer(t)
	path := writeTempData(t, "d.jsonl", "{}\n")

	if _, err := c.Load(context.Background(), "dcim.site", path, WithNoWait(), WithPollInterval(0), WithPollTimeout(0)); err != nil {
		t.Fatalf("Load with WithNoWait: %v", err)
	}
}
