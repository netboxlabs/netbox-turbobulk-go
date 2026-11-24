//go:build e2e

package e2e

import (
	"context"
	"errors"
	"net/url"
	"testing"
	"time"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
)

func TestGetJobErrors(t *testing.T) {
	env := newEnv(t)
	var apiErr *turbobulk.APIError
	_, err := env.Client.GetJob(ctx(t), "00000000-0000-4000-8000-000000000000")
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 404 {
		t.Errorf("unknown job: %T %v", err, err)
	}
	_, err = env.Client.GetJob(ctx(t), "not-a-uuid")
	if !errors.As(err, &apiErr) || (apiErr.StatusCode != 404 && apiErr.StatusCode != 400) {
		t.Errorf("malformed job id: %T %v", err, err)
	}
	if _, err := env.Client.GetJob(ctx(t), ""); !errors.Is(err, turbobulk.ErrTurboBulk) {
		t.Errorf("empty id: %v", err)
	}
}

// slowExport submits an export large enough to still be running on the first poll.
func slowExport(t *testing.T, env *Env) string {
	t.Helper()
	res, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.device", NoWait: true, ForceRefresh: true})
	if err != nil {
		t.Fatalf("Export(NoWait): %v", err)
	}
	// Always let the worker finish so later tests see a quiet queue.
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		env.Client.WaitForJob(c, res.JobID, turbobulk.WaitOptions{PollInterval: 500 * time.Millisecond})
	})
	return res.JobID
}

func TestWaitForJobTimeoutAndCancel(t *testing.T) {
	env := newEnv(t)
	jobID := slowExport(t, env)
	_, err := env.Client.WaitForJob(ctx(t), jobID, turbobulk.WaitOptions{PollInterval: 50 * time.Millisecond, Timeout: time.Millisecond})
	if !errors.Is(err, turbobulk.ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("timeout: %T %v", err, err)
	}
	cancelCtx, cancel := context.WithCancel(ctx(t))
	go func() { time.Sleep(100 * time.Millisecond); cancel() }()
	_, err = env.Client.WaitForJob(cancelCtx, jobID, turbobulk.WaitOptions{PollInterval: 50 * time.Millisecond})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("cancel: %T %v", err, err)
	}
}

func TestRESTHelpers(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("rest")
	env.createSites(t, prefix, 12)

	var status map[string]any
	if err := env.Client.RESTGet(ctx(t), "/api/status/", nil, &status); err != nil {
		t.Fatalf("RESTGet status: %v", err)
	}
	if status["netbox-version"] == nil {
		t.Errorf("status = %v", status)
	}
	var page struct {
		Count int `json:"count"`
	}
	if err := env.Client.RESTGet(ctx(t), "api/dcim/sites/", url.Values{"name__isw": {prefix}, "limit": {"1"}}, &page); err != nil || page.Count != 12 {
		t.Errorf("RESTGet without leading slash: count=%d err=%v", page.Count, err)
	}
	sites, err := turbobulk.RESTList[NetBoxObject](ctx(t), env.Client, "/api/dcim/sites/", url.Values{"name__isw": {prefix}, "limit": {"5"}, "ordering": {"name"}})
	if err != nil {
		t.Fatalf("RESTList: %v", err)
	}
	seen := map[int]bool{}
	for _, s := range sites {
		seen[s.ID] = true
	}
	if len(sites) != 12 || len(seen) != 12 {
		t.Errorf("paginated list = %d rows, %d distinct", len(sites), len(seen))
	}
	raw, err := env.Client.RESTGetAll(ctx(t), "/api/dcim/sites/", url.Values{"name__isw": {env.name("none")}})
	if err != nil || len(raw) != 0 {
		t.Errorf("RESTGetAll empty = %d %v", len(raw), err)
	}
	id, err := env.Client.ObjectTypeID(ctx(t), "dcim", "site")
	if err != nil || id <= 0 {
		t.Fatalf("ObjectTypeID = %d %v", id, err)
	}
	var types struct {
		Results []struct {
			ID int `json:"id"`
		} `json:"results"`
	}
	env.Client.RESTGet(ctx(t), "/api/core/object-types/", url.Values{"app_label": {"dcim"}, "model": {"site"}}, &types)
	if len(types.Results) != 1 || types.Results[0].ID != id {
		t.Errorf("ObjectTypeID %d does not match REST %v", id, types.Results)
	}
	if _, err := env.Client.ObjectTypeID(ctx(t), "dcim", "nosuchmodel"); err == nil {
		t.Error("unknown object type accepted")
	}
	var missing *turbobulk.APIError
	if err := env.Client.RESTGet(ctx(t), "/api/dcim/sites/999999999/", nil, &status); !errors.As(err, &missing) || missing.StatusCode != 404 {
		t.Errorf("404 = %v", err)
	}
}
