//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
)

// Creds is the credentials file written by the local minting script.
type Creds struct {
	URL             string `json:"url"`
	TokenV2         string `json:"token_v2"`
	TokenV2ReadOnly string `json:"token_v2_readonly"`
	TokenV1         string `json:"token_v1"`
	TokenLimited    string `json:"token_limited"`
}

// Fixtures are shared NetBox objects created once per run by TestMain.
type Fixtures struct {
	TagSlug        string
	CustomField    string
	ManufacturerID int
	DeviceTypeID   int
	RoleID         int
}

// Env is the per-test view of the shared environment.
type Env struct {
	Client   *turbobulk.Client
	Creds    Creds
	Fixtures Fixtures
	RunID    string
}

var shared struct {
	ok       bool
	skipMsg  string
	client   *turbobulk.Client
	creds    Creds
	fixtures Fixtures
	runID    string
	// created tracks REST objects TestMain must remove in reverse order.
	created []restRef
	mu      sync.Mutex
}

type restRef struct {
	endpoint string
	id       int
}

func TestMain(m *testing.M) {
	code := func() int {
		if err := setup(); err != nil {
			shared.skipMsg = err.Error()
			if os.Getenv("TURBOBULK_E2E_REQUIRE") == "1" {
				fmt.Fprintln(os.Stderr, "e2e:", err)
				return 1
			}
		}
		defer teardown()
		return m.Run()
	}()
	os.Exit(code)
}

func setup() error {
	var creds Creds
	if path := os.Getenv("TURBOBULK_E2E_CREDS"); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}
		if err := json.Unmarshal(raw, &creds); err != nil {
			return fmt.Errorf("parsing %s: %w", path, err)
		}
	}
	if v := os.Getenv("NETBOX_URL"); v != "" {
		creds.URL = v
	}
	if v := os.Getenv("NETBOX_TOKEN"); v != "" {
		creds.TokenV2 = v
	}
	if creds.URL == "" || creds.TokenV2 == "" {
		return fmt.Errorf("no TurboBulk target configured: set TURBOBULK_E2E_CREDS or NETBOX_URL and NETBOX_TOKEN")
	}
	client, err := turbobulk.New(
		turbobulk.WithBaseURL(creds.URL),
		turbobulk.WithToken(creds.TokenV2),
		turbobulk.WithUserAgent("netbox-turbobulk-go-e2e"),
	)
	if err != nil {
		return err
	}
	probe, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := client.Models(probe); err != nil {
		return fmt.Errorf("TurboBulk at %s is not usable: %w", creds.URL, err)
	}

	id := make([]byte, 3)
	rand.Read(id)
	shared.runID = "tbgo-" + hex.EncodeToString(id)
	shared.client = client
	shared.creds = creds

	if err := createFixtures(); err != nil {
		teardown()
		return fmt.Errorf("creating fixtures: %w", err)
	}
	shared.ok = true
	return nil
}

func createFixtures() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	f := &shared.fixtures
	run := shared.runID

	// Tag and custom field are long-lived (idempotent ensure) so repeated runs
	// do not churn the extras tables; everything else is per run.
	f.TagSlug = "tbgo-e2e"
	if err := ensureREST(ctx, "/api/extras/tags/", url.Values{"slug": {f.TagSlug}}, map[string]any{"name": "tbgo-e2e", "slug": f.TagSlug, "description": "TurboBulk Go client e2e"}); err != nil {
		return err
	}
	f.CustomField = "tbgo_source"
	if err := ensureREST(ctx, "/api/extras/custom-fields/", url.Values{"name": {f.CustomField}}, map[string]any{
		"name": f.CustomField, "type": "text", "object_types": []string{"dcim.site"}, "description": "TurboBulk Go client e2e",
	}); err != nil {
		return err
	}
	var err error
	if f.ManufacturerID, err = createREST(ctx, "/api/dcim/manufacturers/", map[string]any{"name": run + "-mfr", "slug": run + "-mfr"}); err != nil {
		return err
	}
	if f.DeviceTypeID, err = createREST(ctx, "/api/dcim/device-types/", map[string]any{"manufacturer": f.ManufacturerID, "model": run + "-type", "slug": run + "-type", "u_height": 1}); err != nil {
		return err
	}
	if f.RoleID, err = createREST(ctx, "/api/dcim/device-roles/", map[string]any{"name": run + "-role", "slug": run + "-role"}); err != nil {
		return err
	}
	return nil
}

// teardown removes anything left behind under the run prefix, most dependent
// models first, then the fixtures in reverse creation order.
func teardown() {
	if shared.client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	run := shared.runID
	sweep := []struct {
		endpoint string
		params   url.Values
	}{
		{"/api/ipam/ip-addresses/", url.Values{"description__isw": {run}}},
		{"/api/ipam/prefixes/", url.Values{"description__isw": {run}}},
		{"/api/dcim/interfaces/", url.Values{"device": {}}}, // placeholder, interfaces go with devices
		{"/api/dcim/devices/", url.Values{"name__isw": {run}}},
		{"/api/dcim/devices/", url.Values{"name__isw": {"tbgo-scope-" + run}}},
		{"/api/dcim/racks/", url.Values{"name__isw": {run}}},
		{"/api/dcim/sites/", url.Values{"name__isw": {run}}},
		{"/api/dcim/sites/", url.Values{"name__isw": {"tbgo-scope-" + run}}},
		{"/api/dcim/regions/", url.Values{"name__isw": {run}}},
	}
	for _, s := range sweep {
		if s.endpoint == "/api/dcim/interfaces/" {
			continue
		}
		ids, err := listIDs(ctx, s.endpoint, s.params)
		if err == nil && len(ids) > 0 {
			if err := bulkDelete(ctx, s.endpoint, ids); err != nil {
				fmt.Fprintf(os.Stderr, "e2e teardown: %s: %v\n", s.endpoint, err)
			}
		}
	}
	shared.mu.Lock()
	refs := shared.created
	shared.created = nil
	shared.mu.Unlock()
	for i := len(refs) - 1; i >= 0; i-- {
		if err := bulkDelete(ctx, refs[i].endpoint, []int{refs[i].id}); err != nil {
			fmt.Fprintf(os.Stderr, "e2e teardown: %s/%d: %v\n", refs[i].endpoint, refs[i].id, err)
		}
	}
}

// newEnv returns the shared environment or skips the test when none is set up.
func newEnv(t *testing.T) *Env {
	t.Helper()
	if !shared.ok {
		t.Skip(shared.skipMsg)
	}
	return &Env{Client: shared.client, Creds: shared.creds, Fixtures: shared.fixtures, RunID: shared.runID}
}

// name returns a run-scoped object name such as "tbgo-3f9a1c-insert-001".
func (e *Env) name(parts ...string) string {
	return strings.Join(append([]string{e.RunID}, parts...), "-")
}

// clientWithToken builds a second client against the same target.
func (e *Env) clientWithToken(t *testing.T, token string, opts ...turbobulk.Option) *turbobulk.Client {
	t.Helper()
	if token == "" {
		t.Skip("credential not available in this environment")
	}
	all := append([]turbobulk.Option{turbobulk.WithBaseURL(e.Creds.URL), turbobulk.WithToken(token)}, opts...)
	client, err := turbobulk.New(all...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return client
}

// ctx returns a context bounded by the test deadline.
func ctx(t *testing.T) context.Context {
	t.Helper()
	if deadline, ok := t.Deadline(); ok {
		c, cancel := context.WithDeadline(context.Background(), deadline.Add(-5*time.Second))
		t.Cleanup(cancel)
		return c
	}
	c, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	return c
}

// subnet returns an RFC 1918 /24 unique to this run and test so IPAM tests
// never collide with each other or with anything real.
func (e *Env) subnet(t *testing.T, index int) string {
	t.Helper()
	raw, _ := hex.DecodeString(strings.TrimPrefix(e.RunID, "tbgo-"))
	return fmt.Sprintf("10.%d.%d.0/24", raw[0], (int(raw[1])+index)%256)
}

func (e *Env) address(t *testing.T, index, host int) string {
	t.Helper()
	net := e.subnet(t, index)
	return strings.TrimSuffix(net, "0/24") + fmt.Sprintf("%d/24", host)
}

// Row types shared by the tests. Column names follow TurboBulk's JSONL format:
// foreign keys are "<field>_id", tags live in the virtual "_tags" column.
type siteRow struct {
	ID              *int           `json:"id,omitempty"`
	Name            string         `json:"name"`
	Slug            string         `json:"slug"`
	Status          string         `json:"status"`
	Description     string         `json:"description,omitempty"`
	RegionID        *int           `json:"region_id,omitempty"`
	CustomFieldData map[string]any `json:"custom_field_data,omitempty"`
	Tags            []string       `json:"_tags,omitempty"`
}

type deviceRow struct {
	Name         string `json:"name"`
	DeviceTypeID int    `json:"device_type_id"`
	RoleID       int    `json:"role_id"`
	SiteID       int    `json:"site_id"`
	Status       string `json:"status"`
	RackID       *int   `json:"rack_id,omitempty"`
	Position     *int   `json:"position,omitempty"`
	Face         string `json:"face,omitempty"`
	Serial       string `json:"serial,omitempty"`
}

type idRow struct {
	ID int `json:"id"`
}

// writeRows writes rows to a temporary gzipped JSONL file.
func writeRows[T any](t *testing.T, rows []T) string {
	t.Helper()
	path := t.TempDir() + "/rows.jsonl.gz"
	if err := turbobulk.WriteJSONL(path, rows); err != nil {
		t.Fatalf("WriteJSONL: %v", err)
	}
	return path
}

// NetBoxObject is the subset of a REST object the suite inspects.
type NetBoxObject struct {
	ID           int            `json:"id"`
	Name         string         `json:"name"`
	Slug         string         `json:"slug"`
	Description  string         `json:"description"`
	Serial       string         `json:"serial"`
	Address      string         `json:"address"`
	Prefix       string         `json:"prefix"`
	Status       any            `json:"status"`
	CustomFields map[string]any `json:"custom_fields"`
	Tags         []struct {
		Slug string `json:"slug"`
	} `json:"tags"`
	Rack     *struct{ ID int } `json:"rack"`
	Location *struct{ ID int } `json:"location"`
	Site     *struct{ ID int } `json:"site"`
	Region   *struct{ ID int } `json:"region"`
}

func (e *Env) restList(t *testing.T, endpoint string, params url.Values) []NetBoxObject {
	t.Helper()
	objects, err := turbobulk.RESTList[NetBoxObject](ctx(t), e.Client, endpoint, params)
	if err != nil {
		t.Fatalf("RESTList %s: %v", endpoint, err)
	}
	return objects
}

func (e *Env) restCount(t *testing.T, endpoint string, params url.Values) int {
	t.Helper()
	query := url.Values{}
	for k, v := range params {
		query[k] = v
	}
	query.Set("limit", "1")
	var page struct {
		Count int `json:"count"`
	}
	if err := e.Client.RESTGet(ctx(t), endpoint, query, &page); err != nil {
		t.Fatalf("RESTGet %s: %v", endpoint, err)
	}
	return page.Count
}

// cleanup deletes every object matching the filter when the test ends.
func (e *Env) cleanup(t *testing.T, endpoint string, params url.Values) {
	t.Helper()
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		ids, err := listIDs(c, endpoint, params)
		if err != nil {
			t.Logf("cleanup %s: %v", endpoint, err)
			return
		}
		if len(ids) == 0 {
			return
		}
		if err := bulkDelete(c, endpoint, ids); err != nil {
			t.Logf("cleanup %s (%d objects): %v", endpoint, len(ids), err)
		}
	})
}

// createSites loads n sites through TurboBulk and returns them as REST objects.
func (e *Env) createSites(t *testing.T, prefix string, n int) []NetBoxObject {
	t.Helper()
	e.cleanup(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}})
	rows := make([]siteRow, 0, n)
	for i := 1; i <= n; i++ {
		name := fmt.Sprintf("%s-%03d", prefix, i)
		rows = append(rows, siteRow{Name: name, Slug: name, Status: "active", Description: "before"})
	}
	if _, err := e.Client.Load(ctx(t), turbobulk.LoadRequest{Model: "dcim.site", DataPath: writeRows(t, rows), CreateChangelogs: turbobulk.Bool(false)}); err != nil {
		t.Fatalf("creating %d sites: %v", n, err)
	}
	sites := e.restList(t, "/api/dcim/sites/", url.Values{"name__isw": {prefix}, "ordering": {"name"}})
	if len(sites) != n {
		t.Fatalf("setup created %d sites, want %d", len(sites), n)
	}
	return sites
}

//
// Plain REST helpers (independent of the TurboBulk client code under test).
//

func restDo(ctx context.Context, method, endpoint string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := shared.client.NewRequest(ctx, method, endpoint, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := shared.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := shared.client.CheckResponse(resp); err != nil {
		return err
	}
	if out != nil && resp.StatusCode != http.StatusNoContent {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func createREST(ctx context.Context, endpoint string, body map[string]any) (int, error) {
	var created struct {
		ID int `json:"id"`
	}
	if err := restDo(ctx, http.MethodPost, endpoint, body, &created); err != nil {
		return 0, fmt.Errorf("POST %s: %w", endpoint, err)
	}
	shared.mu.Lock()
	shared.created = append(shared.created, restRef{endpoint, created.ID})
	shared.mu.Unlock()
	return created.ID, nil
}

// ensureREST creates an object unless one already matches the lookup.
func ensureREST(ctx context.Context, endpoint string, lookup url.Values, body map[string]any) error {
	var page struct {
		Count int `json:"count"`
	}
	if err := shared.client.RESTGet(ctx, endpoint, lookup, &page); err != nil {
		return err
	}
	if page.Count > 0 {
		return nil
	}
	return restDo(ctx, http.MethodPost, endpoint, body, nil)
}

func listIDs(ctx context.Context, endpoint string, params url.Values) ([]int, error) {
	query := url.Values{"brief": {"1"}}
	for k, v := range params {
		query[k] = v
	}
	objects, err := turbobulk.RESTList[idRow](ctx, shared.client, endpoint, query)
	if err != nil {
		return nil, err
	}
	ids := make([]int, len(objects))
	for i, o := range objects {
		ids[i] = o.ID
	}
	return ids, nil
}

func bulkDelete(ctx context.Context, endpoint string, ids []int) error {
	for len(ids) > 0 {
		chunk := ids
		if len(chunk) > 500 {
			chunk = ids[:500]
		}
		ids = ids[len(chunk):]
		payload := make([]idRow, len(chunk))
		for i, id := range chunk {
			payload[i] = idRow{ID: id}
		}
		if err := restDo(ctx, http.MethodDelete, endpoint, payload, nil); err != nil {
			return err
		}
	}
	return nil
}

// headerTransport adds fixed headers to every request (used for branch-scoped
// REST reads).
type headerTransport struct {
	base    http.RoundTripper
	headers map[string]string
}

func (h *headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	for k, v := range h.headers {
		clone.Header.Set(k, v)
	}
	return h.base.RoundTrip(clone)
}

func removeFile(path string) {
	if path != "" {
		os.Remove(path)
	}
}
