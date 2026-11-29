package turbobulk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestJobDecodeAndHelpers(t *testing.T) {
	raw := `{"job_id":"abc","name":"Bulk Load","status":"completed","created":"2026-11-24T10:00:00Z","started":"2026-11-24T10:00:01Z","completed":"2026-11-24T10:00:03.5Z","user":"admin","error":null,"duration_seconds":2.5,"download_url":null,
	 "data":{"model":"dcim.site","mode":"upsert","dry_run":false,"branch":null,"rows_processed":10,"rows_inserted":4,"rows_updated":6,"rows_affected":10,"changelogs_created":10,"tags_processed":3,"duration_seconds":1.25,"errors":[],
	   "post_hooks":{"fix_denormalized":{"skipped":true,"reason":"not applicable"},"rebuild_search_index":{"success":true,"message":"Reindexed 10 dcim.site objects","reindexed":10,"cached_values":40,"removed_values":0}},
	   "event_dispatch_job_id":"evt-1","custom_thing":{"a":1},"big":123456789012}}`
	var job Job
	if err := json.Unmarshal([]byte(raw), &job); err != nil {
		t.Fatal(err)
	}
	if job.Status != JobCompleted || !job.Status.IsTerminal() || job.Status.IsFailure() {
		t.Error("status helpers")
	}
	if job.Duration() != 2500*time.Millisecond {
		t.Errorf("Duration = %v", job.Duration())
	}
	d := job.Data
	if d.RowsInserted != 4 || d.RowsUpdated != 6 || d.RowsAffected != 10 || d.TagsProcessed != 3 || d.ChangelogsCreated != 10 || d.Mode != "upsert" {
		t.Errorf("counts: %+v", d)
	}
	if d.DurationSeconds == nil || *d.DurationSeconds != 1.25 {
		t.Error("data duration")
	}
	hook := d.PostHooks["rebuild_search_index"]
	if !hook.Success || hook.Message == "" {
		t.Errorf("hook: %+v", hook)
	}
	if n, ok := hook.Int("reindexed"); !ok || n != 10 {
		t.Errorf("hook.Int = %d %v", n, ok)
	}
	if skipped := d.PostHooks["fix_denormalized"]; !skipped.Skipped || skipped.Reason != "not applicable" {
		t.Errorf("skipped hook: %+v", skipped)
	}
	if n, ok := d.Int("big"); !ok || n != 123456789012 {
		t.Errorf("Int(big) = %d %v", n, ok)
	}
	if raw, ok := d.Get("custom_thing"); !ok || string(raw) != `{"a":1}` {
		t.Errorf("Get = %s %v", raw, ok)
	}
	if s, ok := d.String("event_dispatch_job_id"); !ok || s != "evt-1" {
		t.Errorf("String = %q %v", s, ok)
	}
	if _, ok := job.DryRunResult(); ok {
		t.Error("non-dry-run reported a dry run result")
	}
	if job.ValidationError() != nil {
		t.Error("ValidationError on a normal job")
	}
	if !json.Valid(job.Raw) {
		t.Error("Raw not retained")
	}
}

func TestJobDataToleratesSchemaDrift(t *testing.T) {
	var job Job
	raw := `{"job_id":"x","status":"completed","data":{"rows_inserted":"not-a-number","model":"dcim.site"}}`
	if err := json.Unmarshal([]byte(raw), &job); err != nil {
		t.Fatalf("drift must not fail decoding: %v", err)
	}
	if job.Data == nil || len(job.Data.Raw) == 0 {
		t.Fatal("Raw payload lost")
	}
	if s, ok := job.Data.String("model"); !ok || s != "dcim.site" {
		t.Error("raw lookups must still work")
	}
}

func TestDryRunResult(t *testing.T) {
	raw := `{"job_id":"d","status":"completed","data":{"model":"dcim.site","dry_run":true,"valid":false,"rows":3,"warnings":["w1"],"errors":[{"error_type":"foreign_key","message":"Referenced record does not exist","column":"region_id","value":"77"}]}}`
	var job Job
	if err := json.Unmarshal([]byte(raw), &job); err != nil {
		t.Fatal(err)
	}
	result, ok := job.DryRunResult()
	if !ok || result.Valid || result.Rows != 3 || len(result.Errors) != 1 || len(result.Warnings) != 1 || result.Model != "dcim.site" {
		t.Fatalf("result = %+v %v", result, ok)
	}
	err := result.Err()
	var verr *ValidationError
	if !errors.As(err, &verr) || verr.Errors[0].Column != "region_id" {
		t.Fatalf("Err() = %v", err)
	}
	if job.ValidationError() == nil {
		t.Error("ValidationError nil for invalid dry run")
	}

	valid := `{"job_id":"d","status":"completed","data":{"model":"dcim.site","dry_run":true,"valid":true,"rows":3,"warnings":[],"fks_would_nullify":2}}`
	if err := json.Unmarshal([]byte(valid), &job); err != nil {
		t.Fatal(err)
	}
	result, _ = job.DryRunResult()
	if !result.Valid || result.Err() != nil || result.FKsWouldNullify != 2 {
		t.Errorf("valid result: %+v", result)
	}
}

func TestPollBackoffResolve(t *testing.T) {
	b := PollBackoff{}.resolve(time.Second)
	if b.Initial != 250*time.Millisecond || b.Max != 4*time.Second || b.Factor != 1.5 {
		t.Errorf("defaults: %+v", b)
	}
	if d := b.next(b.Initial); d != 375*time.Millisecond {
		t.Errorf("next = %v", d)
	}
	flat := PollBackoff{Factor: 1}.resolve(2 * time.Second)
	if flat.next(flat.Initial) != flat.Initial {
		t.Error("flat factor grew")
	}
	short := PollBackoff{}.resolve(100 * time.Millisecond)
	if short.Initial != 100*time.Millisecond {
		t.Errorf("short interval initial = %v", short.Initial)
	}
	capped := PollBackoff{Initial: time.Second, Max: time.Second, Factor: 3}.resolve(time.Second)
	if capped.next(time.Second) != time.Second {
		t.Error("cap not applied")
	}
}

// jobServer simulates a job progressing through statuses on successive polls.
func jobServer(t *testing.T, statuses []string, finalData string) (http.Handler, *atomic.Int32) {
	t.Helper()
	var polls atomic.Int32
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/plugins/turbobulk/jobs/job-1/" {
			http.NotFound(w, r)
			return
		}
		i := int(polls.Add(1)) - 1
		if i >= len(statuses) {
			i = len(statuses) - 1
		}
		status := statuses[i]
		body := `{"job_id":"job-1","name":"Bulk Load","status":"` + status + `"`
		if status == "completed" || status == "errored" || status == "failed" {
			body += `,"duration_seconds":1.5,"data":` + finalData
		}
		body += `}`
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(body))
	}), &polls
}

func TestWaitForJobProgressAndCompletion(t *testing.T) {
	handler, polls := jobServer(t, []string{"pending", "running", "running", "completed"}, `{"model":"dcim.site","rows_affected":42}`)
	client, _ := newTestClient(t, handler)
	var events []Progress
	job, err := client.WaitForJob(context.Background(), "job-1", WaitOptions{
		PollInterval: 10 * time.Millisecond,
		Operation:    "insert dcim.site",
		Progress:     func(p Progress) { events = append(events, p) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != JobCompleted || polls.Load() != 4 {
		t.Errorf("status=%s polls=%d", job.Status, polls.Load())
	}
	// pending, running, completed status changes + completed event.
	var statusChanges, completed int
	for _, e := range events {
		switch e.Event {
		case EventStatusChange:
			statusChanges++
		case EventCompleted:
			completed++
			if e.RowCount != 42 || e.Message != "Completed: 42 rows affected in 1.5s" {
				t.Errorf("completed event: %+v", e)
			}
		}
	}
	if statusChanges != 3 || completed != 1 {
		t.Errorf("statusChanges=%d completed=%d events=%+v", statusChanges, completed, events)
	}
}

func TestWaitForJobFailure(t *testing.T) {
	handler, _ := jobServer(t, []string{"running", "errored"}, `{"model":"dcim.site","success":false,"error":{"error_type":"foreign_key","message":"Referenced site 9 missing","column":"site_id"}}`)
	client, _ := newTestClient(t, handler)
	_, err := client.WaitForJob(context.Background(), "job-1", WaitOptions{PollInterval: 5 * time.Millisecond})
	var ferr *JobFailedError
	if !errors.As(err, &ferr) || ferr.ErrorType() != ErrorTypeForeignKey || ferr.Job.Status != JobErrored {
		t.Fatalf("got %T %v", err, err)
	}
}

func TestWaitForJobTimeout(t *testing.T) {
	handler, _ := jobServer(t, []string{"running"}, ``)
	client, _ := newTestClient(t, handler)
	_, err := client.WaitForJob(context.Background(), "job-1", WaitOptions{PollInterval: 5 * time.Millisecond, Timeout: 60 * time.Millisecond})
	if !errors.Is(err, ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrTurboBulk) {
		t.Fatalf("got %v", err)
	}
	if errors.Is(err, ErrJobFailed) {
		t.Error("timeout must not read as job failure")
	}
}

func TestWaitForJobCancellation(t *testing.T) {
	handler, _ := jobServer(t, []string{"running"}, ``)
	client, _ := newTestClient(t, handler)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	_, err := client.WaitForJob(ctx, "job-1", WaitOptions{PollInterval: 5 * time.Millisecond})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestWaitForJobRidesOutTransientStatusErrors(t *testing.T) {
	var polls atomic.Int32
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := polls.Add(1)
		switch {
		case n <= 2:
			w.WriteHeader(http.StatusBadGateway)
		case n == 3:
			w.Write([]byte(`{"job_id":"job-1","status":"running"}`))
		default:
			w.Write([]byte(`{"job_id":"job-1","status":"completed","data":{"rows_affected":1}}`))
		}
	}))
	job, err := client.WaitForJob(context.Background(), "job-1", WaitOptions{PollInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatalf("transient 502s should be tolerated: %v", err)
	}
	if job.Status != JobCompleted {
		t.Error(job.Status)
	}
}

func TestWaitForJobGivesUpAfterGrace(t *testing.T) {
	client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}), WithPollFailureGrace(40*time.Millisecond))
	_, err := client.WaitForJob(context.Background(), "job-1", WaitOptions{PollInterval: 5 * time.Millisecond})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 502 {
		t.Fatalf("got %v", err)
	}
}

func TestWaitForJobStopsOnPermanentErrors(t *testing.T) {
	for _, status := range []int{401, 403, 404} {
		var polls atomic.Int32
		client, _ := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			polls.Add(1)
			w.WriteHeader(status)
			w.Write([]byte(`{"detail":"nope"}`))
		}))
		_, err := client.WaitForJob(context.Background(), "job-1", WaitOptions{PollInterval: 5 * time.Millisecond})
		if err == nil || polls.Load() != 1 {
			t.Errorf("status %d: err=%v polls=%d", status, err, polls.Load())
		}
	}
}

func TestGetJobRequiresID(t *testing.T) {
	client, _ := newTestClient(t, http.NotFoundHandler())
	if _, err := client.GetJob(context.Background(), ""); err == nil {
		t.Error("empty id accepted")
	}
	if _, err := client.WaitForJob(context.Background(), "", WaitOptions{}); err == nil {
		t.Error("empty id accepted")
	}
}

func TestPostHookResultDecodesSkippedFlagOrCount(t *testing.T) {
	var data JobData
	err := json.Unmarshal([]byte(`{"post_hooks":{
		"fix_denormalized":{"message":"Fixed 0 denormalized rows","skipped":0,"success":true,"rows_updated":0},
		"fix_counters":{"reason":"not applicable","skipped":true},
		"rebuild_search_index":{"message":"Reindexed 5 dcim.site objects","success":true,"reindexed":5},
		"odd":"disabled"}}`), &data)
	if err != nil {
		t.Fatal(err)
	}
	denorm := data.PostHooks[HookFixDenormalized]
	if !denorm.Success || denorm.Skipped || denorm.Message == "" {
		t.Errorf("numeric skipped misread: %+v", denorm)
	}
	if n, ok := denorm.Int("skipped"); !ok || n != 0 {
		t.Errorf("skipped count = %d %v", n, ok)
	}
	if counters := data.PostHooks[HookFixCounters]; !counters.Skipped || counters.Success || counters.Reason != "not applicable" {
		t.Errorf("flag skipped misread: %+v", counters)
	}
	search := data.PostHooks[HookRebuildSearchIndex]
	if n, _ := search.Int("reindexed"); n != 5 {
		t.Errorf("reindexed = %d", n)
	}
	if odd := data.PostHooks["odd"]; string(odd.Raw) != `"disabled"` || odd.Success {
		t.Errorf("non-object hook = %+v", odd)
	}
}
