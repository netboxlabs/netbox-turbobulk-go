//go:build e2e

package e2e

import (
	"errors"
	"net/url"
	"strings"
	"testing"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
)

func TestDeleteByPrimaryKeyAndNaturalKey(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("delete")
	sites := env.createSites(t, prefix, 6)

	byID := []idRow{{sites[0].ID}, {sites[1].ID}, {sites[2].ID}}
	job, err := env.Client.Delete(ctx(t), turbobulk.DeleteRequest{Model: "dcim.site", DataPath: writeRows(t, byID), CreateChangelogs: turbobulk.Bool(true)})
	if err != nil {
		t.Fatalf("Delete(pk): %v", err)
	}
	if job.Data.RowsDeleted != 3 || job.Data.RowsProcessed != 3 {
		t.Errorf("pk delete data = %s", job.Data.Raw)
	}
	if job.Data.ChangelogsCreated != 3 {
		t.Errorf("changelogs_created = %d", job.Data.ChangelogsCreated)
	}

	bySlug := []map[string]string{{"slug": sites[3].Slug}, {"slug": sites[4].Slug}}
	job, err = env.Client.Delete(ctx(t), turbobulk.DeleteRequest{Model: "dcim.site", DataPath: writeRows(t, bySlug), KeyFields: []string{"slug"}})
	if err != nil {
		t.Fatalf("Delete(slug): %v", err)
	}
	if job.Data.RowsDeleted != 2 {
		t.Errorf("slug delete data = %s", job.Data.Raw)
	}
	remaining := env.restList(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})
	if len(remaining) != 1 || remaining[0].ID != sites[5].ID {
		t.Errorf("remaining = %+v", remaining)
	}
}

func TestDeleteDryRunKeepsRows(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("del-dry")
	sites := env.createSites(t, prefix, 3)
	job, err := env.Client.Delete(ctx(t), turbobulk.DeleteRequest{Model: "dcim.site", DryRun: true, DataPath: writeRows(t, []idRow{{sites[0].ID}, {sites[1].ID}})})
	skipOnDeleteDryRunBug(t, err)
	if err != nil {
		t.Fatalf("Delete(dry): %v", err)
	}
	result, ok := job.DryRunResult()
	if !ok || !result.Valid || result.Rows != 2 {
		t.Errorf("dry run = %+v raw=%s", result, job.Data.Raw)
	}
	if n := env.restCount(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}}); n != 3 {
		t.Errorf("dry run deleted rows: %d left", n)
	}
}

func TestDeleteCascadeNullableFKs(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("cascade")
	site := env.createSites(t, prefix, 1)[0]
	env.cleanup(t, "/api/dcim/racks/", url.Values{"name__isw": {prefix}})
	env.cleanup(t, "/api/dcim/devices/", url.Values{"name__isw": {prefix}})

	if _, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.rack", DataPath: writeRows(t, []map[string]any{{"name": prefix + "-rack", "site_id": site.ID, "status": "active", "u_height": 42, "width": 19}})}); err != nil {
		t.Fatalf("rack: %v", err)
	}
	rack := env.restList(t, "/api/dcim/racks/", url.Values{"name__isw": {prefix}})[0]
	if _, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.device", DataPath: writeRows(t, []deviceRow{{Name: prefix + "-dev", DeviceTypeID: env.Fixtures.DeviceTypeID, RoleID: env.Fixtures.RoleID, SiteID: site.ID, Status: "active", RackID: &rack.ID}})}); err != nil {
		t.Fatalf("device: %v", err)
	}

	dry, err := env.Client.Delete(ctx(t), turbobulk.DeleteRequest{Model: "dcim.rack", DryRun: true, DataPath: writeRows(t, []idRow{{rack.ID}})})
	switch {
	case isDeleteDryRunBug(err):
		t.Logf("skipping dry-run assertions: %s", deleteDryRunBug)
	case err != nil:
		t.Fatalf("Delete(dry): %v", err)
	case dry.Data.FKsWouldNullify < 1:
		t.Errorf("fks_would_nullify = %d: %s", dry.Data.FKsWouldNullify, dry.Data.Raw)
	}

	// Without cascade the device's rack FK blocks the delete.
	_, err = env.Client.Delete(ctx(t), turbobulk.DeleteRequest{Model: "dcim.rack", DataPath: writeRows(t, []idRow{{rack.ID}}), CascadeNullableFKs: turbobulk.Bool(false)})
	var jobErr *turbobulk.JobFailedError
	if !errors.As(err, &jobErr) {
		t.Fatalf("delete without cascade: got %T %v", err, err)
	}
	if jobErr.ErrorType() != turbobulk.ErrorTypeForeignKey {
		t.Errorf("error_type = %q: %v", jobErr.ErrorType(), err)
	}

	job, err := env.Client.Delete(ctx(t), turbobulk.DeleteRequest{Model: "dcim.rack", DataPath: writeRows(t, []idRow{{rack.ID}}), CascadeNullableFKs: turbobulk.Bool(true), PostHooks: map[string]bool{turbobulk.HookRebuildSearchIndex: false}})
	if err != nil {
		t.Fatalf("Delete(cascade): %v", err)
	}
	if job.Data.RowsDeleted != 1 || job.Data.FKsNullified != 1 {
		t.Errorf("cascade data = %s", job.Data.Raw)
	}
	if hook, ok := job.Data.PostHooks[turbobulk.HookRebuildSearchIndex]; ok && hook.Success && !hook.Skipped {
		t.Errorf("rebuild_search_index ran although disabled: %+v", hook)
	}
	devices := env.restList(t, "/api/dcim/devices/", url.Values{"name__isw": {prefix}})
	if len(devices) != 1 || devices[0].Rack != nil {
		t.Errorf("device after cascade = %+v", devices)
	}
	if n := env.restCount(t, "/api/dcim/racks/", url.Values{"name__isw": {prefix}}); n != 0 {
		t.Errorf("racks remaining = %d", n)
	}
}

func TestDeleteProtectedReferenceFails(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("protect")
	site := env.createSites(t, prefix, 1)[0]
	env.cleanup(t, "/api/dcim/devices/", url.Values{"name__isw": {prefix}})
	if _, err := env.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.device", DataPath: writeRows(t, []deviceRow{{Name: prefix + "-dev", DeviceTypeID: env.Fixtures.DeviceTypeID, RoleID: env.Fixtures.RoleID, SiteID: site.ID, Status: "active"}})}); err != nil {
		t.Fatalf("device: %v", err)
	}
	_, err := env.Client.Delete(ctx(t), turbobulk.DeleteRequest{Model: "dcim.site", DataPath: writeRows(t, []idRow{{site.ID}}), CascadeNullableFKs: turbobulk.Bool(true)})
	var jobErr *turbobulk.JobFailedError
	if !errors.As(err, &jobErr) || jobErr.ErrorType() != turbobulk.ErrorTypeForeignKey {
		t.Fatalf("got %T %v", err, err)
	}
	if n := env.restCount(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}}); n != 1 {
		t.Errorf("site count = %d after failed delete", n)
	}
}

// TestDeleteMissingKeyColumnDeletesNothing documents current server behavior:
// rows without the key column match nothing, so the job completes having
// deleted zero rows. Operators who want this to fail can enable the
// error_on_empty_delete guardrail in PLUGINS_CONFIG.
func TestDeleteMissingKeyColumnDeletesNothing(t *testing.T) {
	env := newEnv(t)
	job, err := env.Client.Delete(ctx(t), turbobulk.DeleteRequest{Model: "dcim.site", DataPath: writeRows(t, []map[string]any{{"name": env.name("no-id-here")}})})
	if err != nil {
		var jobErr *turbobulk.JobFailedError
		if errors.As(err, &jobErr) {
			t.Logf("server rejected the key-less delete file: %v", err)
			return
		}
		t.Fatalf("Delete: %v", err)
	}
	if job.Data.RowsDeleted != 0 {
		t.Errorf("rows_deleted = %d for a file without the key column", job.Data.RowsDeleted)
	}
}

// deleteDryRunBug describes a TurboBulk server defect observed during
// development (tracked as TRB-48): BulkDeleteJob writes its result inside the atomic block it has
// just marked for rollback, so every delete dry run ends with Django's
// TransactionManagementError. Load dry runs are unaffected.
const deleteDryRunBug = "TurboBulk server bug TRB-48: delete dry runs fail with TransactionManagementError (set_result after set_rollback inside atomic)"

func isDeleteDryRunBug(err error) bool {
	return err != nil && strings.Contains(err.Error(), "TransactionManagementError")
}

func skipOnDeleteDryRunBug(t *testing.T, err error) {
	t.Helper()
	if isDeleteDryRunBug(err) {
		t.Skip(deleteDryRunBug)
	}
}
