//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
)

type branch struct {
	ID       int    `json:"id"`
	Name     string `json:"name"`
	SchemaID string `json:"schema_id"`
	Status   struct {
		Value string `json:"value"`
	} `json:"status"`
}

// createBranch provisions a netbox-branching branch and removes it afterwards.
func createBranch(t *testing.T, env *Env) *branch {
	t.Helper()
	var probe map[string]any
	if err := env.Client.RESTGet(ctx(t), "/api/plugins/branching/branches/", url.Values{"limit": {"1"}}, &probe); err != nil {
		var apiErr *turbobulk.APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == 404 {
			t.Skip("netbox-branching is not installed on the target")
		}
		t.Fatalf("branching probe: %v", err)
	}
	var created branch
	if err := restDo(ctx(t), http.MethodPost, "/api/plugins/branching/branches/", map[string]any{"name": env.name("branch"), "description": "TurboBulk Go client e2e"}, &created); err != nil {
		t.Fatalf("create branch: %v", err)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		if err := restDo(c, http.MethodDelete, fmt.Sprintf("/api/plugins/branching/branches/%d/", created.ID), nil, nil); err != nil {
			t.Logf("deleting branch %s: %v", created.Name, err)
		}
	})
	deadline := time.Now().Add(10 * time.Minute)
	for created.Status.Value != "ready" {
		if time.Now().After(deadline) {
			t.Fatalf("branch %s never became ready (status %s)", created.Name, created.Status.Value)
		}
		if created.Status.Value == "failed" {
			t.Fatalf("branch %s failed to provision", created.Name)
		}
		time.Sleep(2 * time.Second)
		if err := env.Client.RESTGet(ctx(t), fmt.Sprintf("/api/plugins/branching/branches/%d/", created.ID), nil, &created); err != nil {
			t.Fatalf("poll branch: %v", err)
		}
	}
	return &created
}

func TestBranchScopedOperations(t *testing.T) {
	env := newEnv(t)
	br := createBranch(t, env)
	prefix := env.name("branch-site")
	// A client whose REST reads are scoped to the branch via the branching header.
	inBranch := env.clientWithToken(t, env.Creds.TokenV2, turbobulk.WithHTTPClient(&http.Client{Transport: &headerTransport{base: http.DefaultTransport, headers: map[string]string{"X-NetBox-Branch": br.SchemaID}}}))

	rows := make([]siteRow, 0, 5)
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("%s-%d", prefix, i)
		rows = append(rows, siteRow{Name: name, Slug: name, Status: "active", Tags: []string{env.Fixtures.TagSlug}})
	}
	job, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, rows), Branch: br.Name})
	if err != nil {
		t.Fatalf("Load(branch): %v", err)
	}
	if job.Data.RowsInserted != 5 || job.Data.Branch != br.Name {
		t.Errorf("branch load data = %s", job.Data.Raw)
	}
	if len(job.Data.EventDispatchNote) == 0 || job.Data.EventDispatchJobID != "" {
		t.Errorf("events should be skipped for branch loads: %s", job.Data.Raw)
	}
	if n := env.restCount(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}}); n != 0 {
		t.Errorf("main has %d branch sites", n)
	}
	var page struct {
		Count int `json:"count"`
	}
	if err := inBranch.RESTGet(ctx(t), "/api/dcim/sites/", url.Values{"name__isw": {prefix}, "limit": {"1"}}, &page); err != nil || page.Count != 5 {
		t.Errorf("branch REST count = %d err=%v", page.Count, err)
	}

	export, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: map[string]any{"name__startswith": prefix}, Branch: br.Name, IncludeTags: turbobulk.Bool(true), ForceRefresh: true})
	if err != nil {
		t.Fatalf("Export(branch): %v", err)
	}
	t.Cleanup(func() { removeFile(export.Path) })
	if export.RowCount != 5 || len(readExport(t, export.Path)) != 5 {
		t.Errorf("branch export = %+v", export)
	}
	mainExport, err := env.Client.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: map[string]any{"name__startswith": prefix}, NoDownload: true, ForceRefresh: true})
	if err != nil {
		t.Fatalf("Export(main): %v", err)
	}
	if mainExport.RowCount != 0 {
		t.Errorf("main export sees %d branch rows", mainExport.RowCount)
	}

	ids, err := turbobulk.RESTList[idRow](ctx(t), inBranch, "/api/dcim/sites/", url.Values{"name__isw": {prefix}, "brief": {"1"}})
	if err != nil || len(ids) != 5 {
		t.Fatalf("branch ids = %v %v", ids, err)
	}
	del, err := env.Client.Delete(ctx(t), turbobulk.DeleteRequest{Model: "dcim.site", DataPath: writeRows(t, ids[:2]), Branch: br.Name})
	if err != nil {
		t.Fatalf("Delete(branch): %v", err)
	}
	if del.Data.RowsDeleted != 2 {
		t.Errorf("branch delete data = %s", del.Data.Raw)
	}
	if err := inBranch.RESTGet(ctx(t), "/api/dcim/sites/", url.Values{"name__isw": {prefix}, "limit": {"1"}}, &page); err != nil || page.Count != 3 {
		t.Errorf("branch REST count after delete = %d err=%v", page.Count, err)
	}
	// Operating on a branch that is not ready is rejected up front.
	_, err = env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, rows[:1]), Branch: strings.ToUpper(br.Name) + "-missing"})
	var apiErr *turbobulk.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 400 {
		t.Errorf("missing branch: %v", err)
	}
}
