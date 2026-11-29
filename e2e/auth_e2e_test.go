//go:build e2e

package e2e

import (
	"errors"
	"net/url"
	"strings"
	"testing"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
)

func TestTokenVersions(t *testing.T) {
	env := newEnv(t)
	prefix := env.name("v1")
	env.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})
	v1 := env.clientWithToken(t, env.Creds.TokenV1)
	if !strings.HasPrefix(env.Creds.TokenV2, "nbt_") || strings.HasPrefix(env.Creds.TokenV1, "nbt_") {
		t.Fatalf("credentials file has unexpected token shapes")
	}
	if _, err := v1.Models(ctx(t)); err != nil {
		t.Fatalf("legacy token: Models: %v", err)
	}
	job, err := v1.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, []siteRow{{Name: prefix, Slug: prefix, Status: "active"}}), CreateChangelogs: turbobulk.Bool(false)})
	if err != nil {
		t.Fatalf("legacy token: Load: %v", err)
	}
	if job.Data.RowsInserted != 1 {
		t.Errorf("v1 load data = %s", job.Data.Raw)
	}
}

func TestInvalidTokensAreAuthenticationErrors(t *testing.T) {
	env := newEnv(t)
	// A random legacy-format token: never a real one (the NetBox demo data set
	// ships a well-known 40-hex token, so a fixed value would be a bad choice).
	legacy := strings.Repeat("f", 40-len(env.RunID)) + strings.TrimPrefix(env.RunID, "tbgo-") + "ffffff"
	for _, token := range []string{"nbt_bogus.bogusbogusbogusbogusbogusbogusbogus", legacy[:40]} {
		client := env.clientWithToken(t, token, turbobulk.WithoutRetry())
		_, err := client.Models(ctx(t))
		var authErr *turbobulk.AuthenticationError
		// NetBox answers 403 for a bad token on endpoints that allow anonymous
		// reads and 401 elsewhere; both are authentication failures to us.
		if !errors.As(err, &authErr) || !errors.Is(err, turbobulk.ErrAuthentication) || (authErr.StatusCode != 401 && authErr.StatusCode != 403) {
			t.Errorf("%s: got %T %v", token[:8], err, err)
			continue
		}
		if !strings.HasPrefix(token, "nbt_") && authErr.Hint == "" {
			t.Errorf("legacy-format token should carry a v2 hint: %+v", authErr)
		}
	}
}

func TestReadOnlyTokenCannotWrite(t *testing.T) {
	env := newEnv(t)
	ro := env.clientWithToken(t, env.Creds.TokenV2ReadOnly)
	if _, err := ro.Models(ctx(t)); err != nil {
		t.Fatalf("read-only token should read: %v", err)
	}
	export, err := ro.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: map[string]any{"id__lt": 0}, NoDownload: true})
	if err != nil {
		t.Fatalf("read-only token should export: %v", err)
	}
	_ = export
	_, err = ro.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, []siteRow{{Name: env.name("ro"), Slug: env.name("ro"), Status: "active"}})})
	var denied *turbobulk.PermissionDeniedError
	if !errors.As(err, &denied) || !errors.Is(err, turbobulk.ErrPermissionDenied) || denied.StatusCode != 403 {
		t.Fatalf("Load with read-only token: got %T %v", err, err)
	}
	if !strings.Contains(strings.ToLower(denied.Detail), "read-only") && !strings.Contains(strings.ToLower(denied.Detail), "write") {
		t.Errorf("detail = %q", denied.Detail)
	}
	_, err = ro.Delete(ctx(t), turbobulk.DeleteRequest{Model: "dcim.site", DataPath: writeRows(t, []idRow{{1}}), DryRun: true})
	if !errors.Is(err, turbobulk.ErrPermissionDenied) {
		t.Errorf("Delete with read-only token: %v", err)
	}
}

func TestConstrainedUserPermissions(t *testing.T) {
	env := newEnv(t)
	limited := env.clientWithToken(t, env.Creds.TokenLimited)
	inScope := "tbgo-scope-" + env.RunID
	env.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {inScope}})
	outside := env.name("outside-scope")
	env.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {outside}})

	// No permission at all on devices: refused at the request boundary.
	_, err := limited.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.device", DataPath: writeRows(t, []deviceRow{{Name: "x", DeviceTypeID: 1, RoleID: 1, SiteID: 1, Status: "active"}})})
	var denied *turbobulk.PermissionDeniedError
	if !errors.As(err, &denied) || !strings.Contains(denied.Detail, "dcim.add_device") {
		t.Errorf("device load by limited user: %T %v", err, err)
	}

	// Add permission constrained to name__startswith 'tbgo-scope-': in-scope rows load.
	job, err := limited.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, []siteRow{{Name: inScope + "-1", Slug: inScope + "-1", Status: "active"}}), CreateChangelogs: turbobulk.Bool(false)})
	if err != nil {
		t.Fatalf("in-scope load: %v", err)
	}
	if job.Data.RowsInserted != 1 || job.User == "" {
		t.Errorf("in-scope data = %s user=%q", job.Data.Raw, job.User)
	}
	// Out-of-scope rows are refused by row-level authorization and nothing is written.
	_, err = limited.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, []siteRow{
		{Name: inScope + "-2", Slug: inScope + "-2", Status: "active"},
		{Name: outside, Slug: outside, Status: "active"},
	}), CreateChangelogs: turbobulk.Bool(false)})
	if err == nil {
		t.Fatal("out-of-scope load succeeded")
	}
	if !errors.Is(err, turbobulk.ErrJobFailed) && !errors.Is(err, turbobulk.ErrPermissionDenied) {
		t.Errorf("out-of-scope load: %T %v", err, err)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "permission") {
		t.Errorf("error should explain the permission failure: %v", err)
	}
	if n := env.restCount(t, "/api/dcim/sites/", url.Values{"name__isw": {inScope}}); n != 1 {
		t.Errorf("site count = %d, want 1 (the mixed batch must be atomic)", n)
	}
	if n := env.restCount(t, "/api/dcim/sites/", url.Values{"name__isw": {outside}}); n != 0 {
		t.Errorf("out-of-scope site was created")
	}
	// View permission is unconstrained, so exports work.
	export, err := limited.Export(ctx(t), turbobulk.ExportRequest{Model: "dcim.site", Filters: map[string]any{"name__startswith": inScope}, ForceRefresh: true, NoDownload: true})
	if err != nil {
		t.Fatalf("limited export: %v", err)
	}
	if export.RowCount != 1 {
		t.Errorf("limited export = %+v", export)
	}
}
