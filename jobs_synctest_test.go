//go:build go1.25

// This file is gated to Go 1.25+, where testing/synctest became generally
// available. The module's go directive stays at 1.24: a build constraint raises
// the language version for this file alone, and a test file is invisible to
// consumers, so nothing here asks anyone to upgrade. CI runs on a newer
// toolchain and executes these; the minimum-go job at the declared floor
// excludes the file cleanly.
//
// What lives here is the set of assertions wall-clock tests cannot make. The
// tests in jobs_test.go drive the same code with a 1ms poll interval and prove
// the paths work; these prove *when* things happen — that the default interval is
// one second and the default timeout one hour, neither of which a test can wait
// for, and that a poll times out at the configured moment rather than merely
// eventually.
//
// Real network I/O is not durably blocking, so a bubble containing an httptest
// server would stop time advancing and deadlock. Everything here therefore goes
// through a synthetic http.RoundTripper that answers in memory.

package turbobulk

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// roundTripFunc adapts a function to http.RoundTripper.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// syntheticClient returns a Client whose transport answers every request from
// respond, with no socket involved. respond receives the request count, starting
// at 1, so a test can script a sequence of job statuses.
func syntheticClient(t *testing.T, respond func(n int64) (status int, body string)) (*Client, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	c, err := New(
		WithBaseURL("https://nb.example.test"),
		WithToken("nbt_k.v"),
		WithHTTPClient(&http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				code, body := respond(calls.Add(1))
				return &http.Response{
					StatusCode: code,
					Status:     http.StatusText(code),
					Body:       io.NopCloser(bytes.NewReader([]byte(body))),
					Header:     make(http.Header),
					Request:    r,
				}, nil
			}),
		}),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c, &calls
}

const runningJob = `{"job_id":"j1","status":"running"}`

// TestDefaultPollIntervalIsOneSecond covers defaultPollInterval, which no other
// test can reach: asserting it means observing a one-second gap between polls,
// and no suite waits for that. Under a fake clock it is exact.
func TestDefaultPollIntervalIsOneSecond(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, calls := syntheticClient(t, func(int64) (int, string) {
			return http.StatusOK, runningJob
		})

		// The job never completes, so the call is cancelled at the end. A bubbled
		// goroutine still blocked when the root function returns is a deadlock as
		// far as synctest is concerned, and it panics rather than hanging.
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			// No WithPollInterval, so the package default applies.
			_, _ = c.WaitForJob(ctx, "j1")
		}()

		// One poll happens immediately, before any time has passed.
		synctest.Wait()
		if got := calls.Load(); got != 1 {
			t.Fatalf("polls before any time passed = %d, want 1", got)
		}

		// Each subsequent second produces exactly one more.
		for i := 2; i <= 5; i++ {
			time.Sleep(time.Second)
			synctest.Wait()
			if got := calls.Load(); got != int64(i) {
				t.Errorf("after %ds, polls = %d, want %d", i-1, got, i)
			}
		}

		cancel()
		<-done
	})
}

// TestDefaultPollTimeoutIsOneHour covers defaultPollTimeout the same way. A job
// stuck running must give up after exactly an hour — not at 59 minutes, and not
// never.
func TestDefaultPollTimeoutIsOneHour(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, _ := syntheticClient(t, func(int64) (int, string) {
			return http.StatusOK, runningJob
		})

		var err error
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, err = c.WaitForJob(context.Background(), "j1")
		}()

		// Still polling one second before the deadline.
		time.Sleep(time.Hour - time.Second)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("WaitForJob gave up before the one-hour default elapsed")
		default:
		}

		// And finished once the hour is up.
		time.Sleep(2 * time.Second)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("WaitForJob still polling after the one-hour default elapsed")
		}
		<-done // already closed; makes the goroutine's exit explicit
		if err == nil || !strings.Contains(err.Error(), "timed out") {
			t.Errorf("err = %v, want a timeout", err)
		}
	})
}

// TestPollTimeoutOvershootsByOnePollInterval pins what the poll timeout actually
// does, which is not quite what WithPollTimeout's doc comment promises.
//
// waitForJob tests `time.Now().After(deadline)` at the top of each iteration.
// At the deadline itself After is false, so it polls once more — a request issued
// after the caller's budget has already run out — then waits a full interval
// before noticing. The timeout therefore fires at deadline + pollInterval rather
// than at the deadline, and "caps how long a job is polled" is off by an interval.
//
// With the defaults (1s interval, 1h timeout) the overshoot is a second in an
// hour and nobody would notice. It is proportionally worse the coarser the
// interval: a 10-minute timeout with a 5-minute interval gives up at 15 minutes.
//
// This test encodes the real behaviour rather than the intended behaviour, so the
// suite is honest about it and the diff shows the improvement when it is fixed.
// It was found by giving these tests a deterministic clock — no wall-clock test
// could assert *when* a timeout fires.
func TestPollTimeoutOvershootsByOnePollInterval(t *testing.T) {
	t.Parallel()
	cases := []struct {
		interval, timeout, wantElapsed time.Duration
	}{
		{time.Second, 30 * time.Minute, 30*time.Minute + time.Second},
		{5 * time.Minute, 10 * time.Minute, 15 * time.Minute},
		{time.Minute, time.Minute, 2 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.interval.String()+"/"+tc.timeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, calls := syntheticClient(t, func(int64) (int, string) {
					return http.StatusOK, runningJob
				})

				start := time.Now()
				var elapsed time.Duration
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, _ = c.WaitForJob(context.Background(), "j1",
						WithPollInterval(tc.interval),
						WithPollTimeout(tc.timeout),
					)
					elapsed = time.Since(start)
				}()

				<-done
				if elapsed != tc.wantElapsed {
					t.Errorf("gave up after %s, want %s (deadline %s + one %s interval)",
						elapsed, tc.wantElapsed, tc.timeout, tc.interval)
				}
				// The last of those polls went out after the deadline had passed.
				wantPolls := int64(tc.timeout/tc.interval) + 1
				if got := calls.Load(); got != wantPolls {
					t.Errorf("polls = %d, want %d", got, wantPolls)
				}
			})
		})
	}
}

// TestContextDeadlineAndPollTimeoutRace pins the claim in WithPollTimeout's doc
// comment: "Context cancellation is honored independently; whichever fires first
// ends the poll." Both orderings are checked, which needs the two deadlines far
// enough apart to distinguish — impossible to do quickly with a real clock.
//
// The context path is exact, because it is a select case that wakes the moment
// the context is done. The poll-timeout path carries the one-interval overshoot
// described on TestPollTimeoutOvershootsByOnePollInterval, which is visible here
// as 11m for a 10m timeout with a 1m interval. The claim still holds either way:
// the earlier of the two is what ends the call.
func TestContextDeadlineAndPollTimeoutRace(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		ctxTimeout  time.Duration
		pollTimeout time.Duration
		wantAfter   time.Duration
		wantErr     string
	}{
		{"context wins", 10 * time.Minute, time.Hour, 10 * time.Minute, "context deadline exceeded"},
		{"poll timeout wins", time.Hour, 10 * time.Minute, 11 * time.Minute, "timed out"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, _ := syntheticClient(t, func(int64) (int, string) {
					return http.StatusOK, runningJob
				})

				ctx, cancel := context.WithTimeout(context.Background(), tc.ctxTimeout)
				defer cancel()

				start := time.Now()
				var err error
				var elapsed time.Duration
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, err = c.WaitForJob(ctx, "j1",
						WithPollInterval(time.Minute),
						WithPollTimeout(tc.pollTimeout),
					)
					elapsed = time.Since(start)
				}()

				<-done
				if elapsed != tc.wantAfter {
					t.Errorf("ended after %s, want %s", elapsed, tc.wantAfter)
				}
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("err = %v, want it to mention %q", err, tc.wantErr)
				}
			})
		})
	}
}

// TestProgressElapsedIsAccurate covers the Elapsed field a progress callback
// receives. A wall-clock test can only assert it is roughly increasing; here the
// values are exact.
func TestProgressElapsedIsAccurate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// running, running, running, then completed on the fourth poll.
		c, _ := syntheticClient(t, func(n int64) (int, string) {
			if n < 4 {
				return http.StatusOK, runningJob
			}
			return http.StatusOK, `{"job_id":"j1","status":"completed"}`
		})

		var elapsed []time.Duration
		var statuses []Status
		if _, err := c.WaitForJob(context.Background(), "j1",
			WithPollInterval(10*time.Second),
			WithProgress(func(p Progress) {
				elapsed = append(elapsed, p.Elapsed)
				statuses = append(statuses, p.Status)
			}),
		); err != nil {
			t.Fatalf("WaitForJob: %v", err)
		}

		// "running" is reported once on the first poll at t=0; "completed" on the
		// fourth, three 10-second intervals later.
		wantStatuses := []Status{StatusRunning, StatusCompleted}
		wantElapsed := []time.Duration{0, 30 * time.Second}
		if len(statuses) != len(wantStatuses) {
			t.Fatalf("statuses = %v, want %v", statuses, wantStatuses)
		}
		for i := range wantStatuses {
			if statuses[i] != wantStatuses[i] {
				t.Errorf("status[%d] = %q, want %q", i, statuses[i], wantStatuses[i])
			}
			if elapsed[i] != wantElapsed[i] {
				t.Errorf("elapsed[%d] = %s, want %s", i, elapsed[i], wantElapsed[i])
			}
		}
	})
}
