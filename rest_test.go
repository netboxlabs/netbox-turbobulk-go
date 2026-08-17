package turbobulk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go/internal/testutil"
)

func TestRESTGetNormalizesEndpointAndParams(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"count":1,"results":[{"id":1}]}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.RESTGet(context.Background(), "api/dcim/sites/", url.Values{"name": {"nyc"}})
	if err != nil {
		t.Fatalf("RESTGet: %v", err)
	}
	rec := srv.Last(t)
	if rec.Path != "/api/dcim/sites/" {
		t.Errorf("path = %q, want a leading slash to be added", rec.Path)
	}
	if !strings.Contains(rec.Query, "name=nyc") {
		t.Errorf("query = %q, missing name=nyc", rec.Query)
	}
	if got["count"] != float64(1) {
		t.Errorf("count = %v", got["count"])
	}
}

func TestRESTGetAllFollowsPagination(t *testing.T) {
	t.Parallel()
	var srvURL string
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		offset := r.URL.Query().Get("offset")
		switch offset {
		case "", "0":
			_, _ = fmt.Fprintf(w, `{"results":[{"id":1},{"id":2}],"next":%q}`,
				srvURL+"/api/dcim/sites/?limit=1000&offset=1000")
		case "1000":
			_, _ = fmt.Fprintf(w, `{"results":[{"id":3}],"next":null}`)
		default:
			t.Errorf("unexpected offset %q", offset)
		}
	})
	srvURL = srv.URL
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.RESTGetAll(context.Background(), "/api/dcim/sites/", nil)
	if err != nil {
		t.Fatalf("RESTGetAll: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d results, want 3", len(got))
	}
	if got[2]["id"] != float64(3) {
		t.Errorf("results[2][id] = %v, want 3", got[2]["id"])
	}

	first := srv.Requests()[0]
	if !strings.Contains(first.Query, "limit=1000") {
		t.Errorf("first query = %q, want limit=1000", first.Query)
	}
}

func TestRESTGetAllStopsOnEmptyNext(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"results":[{"id":1}],"next":""}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.RESTGetAll(context.Background(), "/api/dcim/sites/", nil)
	if err != nil {
		t.Fatalf("RESTGetAll: %v", err)
	}
	if len(got) != 1 {
		t.Errorf("got %d results, want 1", len(got))
	}
	if n := len(srv.Requests()); n != 1 {
		t.Errorf("made %d requests, want 1", n)
	}
}

func TestRESTGetAllHandlesLongAscendingSequence(t *testing.T) {
	t.Parallel()
	var srvURL string
	nextOffset := map[string]string{"": "1000", "1000": "2000", "2000": "3000"}
	const wantPages = 4 // offsets "", 1000, 2000, 3000

	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		offset := r.URL.Query().Get("offset")
		if next, ok := nextOffset[offset]; ok {
			_, _ = fmt.Fprintf(w, `{"results":[{"offset":%q}],"next":%q}`, offset,
				srvURL+"/api/dcim/sites/?limit=1000&offset="+next)
			return
		}
		if offset == "3000" {
			_, _ = w.Write([]byte(`{"results":[{"offset":"3000"}],"next":null}`))
			return
		}
		t.Errorf("unexpected offset %q", offset)
	})
	srvURL = srv.URL
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.RESTGetAll(context.Background(), "/api/dcim/sites/", nil)
	if err != nil {
		t.Fatalf("RESTGetAll: %v", err)
	}
	// A strictly ascending offset sequence must run to completion: the
	// cycle guard must never fire early and silently truncate real results.
	if len(got) != wantPages {
		t.Fatalf("got %d results, want %d — one per page", len(got), wantPages)
	}
	if n := len(srv.Requests()); n != wantPages {
		t.Errorf("made %d requests, want %d", n, wantPages)
	}
}

func TestRESTGetAllStopsOnConstantOffsetCycle(t *testing.T) {
	t.Parallel()
	var srvURL string
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		// Every response reports the same next offset no matter what was
		// requested — a server that never advances.
		_, _ = fmt.Fprintf(w, `{"results":[{"id":1}],"next":%q}`,
			srvURL+"/api/dcim/sites/?limit=1000&offset=1000")
	})
	srvURL = srv.URL
	c := mustClient(t, srv.URL, "nbt_k.v")

	// Bounded so a regression that reintroduces the infinite loop fails the
	// test quickly instead of hanging the run.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	got, err := c.RESTGetAll(ctx, "/api/dcim/sites/", nil)
	// A cycle means the result set is incomplete, so it must be an error:
	// returning the partial rows with a nil error would be indistinguishable
	// from a complete listing.
	if err == nil {
		t.Fatalf("RESTGetAll succeeded on a cycling server, got %d rows", len(got))
	}
	var verr *ValidationError
	if !errors.As(err, &verr) {
		t.Errorf("error is %T, want *ValidationError: %v", err, err)
	}
	if got != nil {
		t.Errorf("got %d rows alongside the error, want nil", len(got))
	}
	// Two requests are made (offset "" then "1000") before the repeated
	// offset "1000" is caught.
	if n := len(srv.Requests()); n != 2 {
		t.Errorf("made %d requests, want 2 (initial + one repeat before the cycle is caught)", n)
	}
}

func TestRESTGetAllStopsOnAlternatingOffsetCycle(t *testing.T) {
	t.Parallel()
	var srvURL string
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		// Ping-pongs between offset 0 and 1000 forever: offset=0 -> 1000 ->
		// 0 -> 1000 -> ... A single-previous-offset check would never catch
		// this; a set of every offset seen does.
		offset := r.URL.Query().Get("offset")
		next := "1000"
		if offset == "1000" {
			next = "0"
		}
		_, _ = fmt.Fprintf(w, `{"results":[{"offset":%q}],"next":%q}`, offset,
			srvURL+"/api/dcim/sites/?limit=1000&offset="+next)
	})
	srvURL = srv.URL
	c := mustClient(t, srv.URL, "nbt_k.v")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	got, err := c.RESTGetAll(ctx, "/api/dcim/sites/", url.Values{"offset": {"0"}})
	if err == nil {
		t.Fatalf("RESTGetAll succeeded on a cycling server, got %d rows", len(got))
	}
	var verr *ValidationError
	if !errors.As(err, &verr) {
		t.Errorf("error is %T, want *ValidationError: %v", err, err)
	}
	// offset=0 -> request, next says 1000 (new, continue) -> request,
	// next says 0 again (already seen) -> stop. Two requests total.
	if n := len(srv.Requests()); n != 2 {
		t.Errorf("made %d requests, want the offset cycle (0 -> 1000 -> 0 -> ...) caught after 2", n)
	}
}

// TestRESTGetAllFailsOnMalformedPage covers every response shape that would
// otherwise drop rows or end pagination early without the caller knowing. The
// first page is always well-formed and carries a row, so a nil error here
// would mean a partial result set was passed off as complete.
func TestRESTGetAllFailsOnMalformedPage(t *testing.T) {
	tests := []struct {
		name string
		// secondPage is the body served for offset=1000; srvURL is
		// substituted for %s.
		secondPage string
	}{
		{"next has no offset", `{"results":[{"id":2}],"next":"%s/api/dcim/sites/?cursor=opaque"}`},
		{"next does not parse", `{"results":[{"id":2}],"next":"http://[::1"}`},
		{"results key absent", `{"count":2,"next":null}`},
		{"results not an array", `{"results":"oops","next":null}`},
		{"result element not an object", `{"results":[{"id":2},42],"next":null}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var srvURL string
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("offset") == "" {
					_, _ = fmt.Fprintf(w, `{"results":[{"id":1}],"next":%q}`,
						srvURL+"/api/dcim/sites/?limit=1000&offset=1000")
					return
				}
				body := tt.secondPage
				if strings.Contains(body, "%s") {
					body = fmt.Sprintf(body, srvURL)
				}
				_, _ = w.Write([]byte(body))
			})
			srvURL = srv.URL
			c := mustClient(t, srv.URL, "nbt_k.v")

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			got, err := c.RESTGetAll(ctx, "/api/dcim/sites/", nil)
			if err == nil {
				t.Fatalf("RESTGetAll succeeded on a malformed page, got %d rows", len(got))
			}
			var verr *ValidationError
			if !errors.As(err, &verr) {
				t.Errorf("error is %T, want *ValidationError: %v", err, err)
			}
			if got != nil {
				t.Errorf("got %d rows alongside the error, want nil", len(got))
			}
		})
	}
}

func TestRESTGetAllHonorsCallerLimitAsPageSize(t *testing.T) {
	var srvURL string
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("offset") {
		case "":
			_, _ = fmt.Fprintf(w, `{"results":[{"id":1},{"id":2}],"next":%q}`,
				srvURL+"/api/dcim/sites/?limit=2&offset=2")
		case "2":
			_, _ = w.Write([]byte(`{"results":[{"id":3}],"next":null}`))
		default:
			t.Errorf("unexpected offset %q", r.URL.Query().Get("offset"))
		}
	})
	srvURL = srv.URL
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.RESTGetAll(context.Background(), "/api/dcim/sites/", url.Values{"limit": {"2"}})
	if err != nil {
		t.Fatalf("RESTGetAll: %v", err)
	}
	// limit sets the page size only; every page is still fetched.
	if len(got) != 3 {
		t.Errorf("got %d results, want 3", len(got))
	}
	for i, rec := range srv.Requests() {
		q, _ := url.ParseQuery(rec.Query)
		if q.Get("limit") != "2" {
			t.Errorf("request %d limit = %q, want the caller's 2", i, q.Get("limit"))
		}
	}
}

func TestRESTGetAllDoesNotMutateCallerParams(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"results":[{"id":1}],"next":""}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	params := url.Values{"name": {"nyc"}}
	want := url.Values{"name": {"nyc"}}

	if _, err := c.RESTGetAll(context.Background(), "/api/dcim/sites/", params); err != nil {
		t.Fatalf("RESTGetAll (1st call): %v", err)
	}
	if !reflect.DeepEqual(params, want) {
		t.Fatalf("params mutated after 1st call: got %v, want %v", params, want)
	}

	// A second call with the *same* map must not see any limit/offset that
	// leaked in from the first call.
	if _, err := c.RESTGetAll(context.Background(), "/api/dcim/sites/", params); err != nil {
		t.Fatalf("RESTGetAll (2nd call): %v", err)
	}
	if !reflect.DeepEqual(params, want) {
		t.Errorf("params mutated after 2nd call: got %v, want %v", params, want)
	}
}

func TestContentTypeIDReturnsMatch(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"results":[{"id":42,"app_label":"dcim","model":"interface"}]}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.ContentTypeID(context.Background(), "dcim", "interface")
	if err != nil {
		t.Fatalf("ContentTypeID: %v", err)
	}
	if got != 42 {
		t.Errorf("ContentTypeID = %d, want 42", got)
	}
	rec := srv.Last(t)
	if rec.Path != "/api/core/object-types/" {
		t.Errorf("path = %q", rec.Path)
	}
	q, _ := url.ParseQuery(rec.Query)
	if q.Get("app_label") != "dcim" || q.Get("model") != "interface" {
		t.Errorf("query = %q", rec.Query)
	}
}

func TestContentTypeIDNotFound(t *testing.T) {
	t.Parallel()
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"results":[]}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	_, err := c.ContentTypeID(context.Background(), "dcim", "nonexistent")
	if err == nil {
		t.Fatal("ContentTypeID succeeded with no results")
	}
	if !errors.Is(err, ErrTurboBulk) {
		t.Errorf("error does not unwrap to ErrTurboBulk: %v", err)
	}
	if !strings.Contains(err.Error(), "dcim.nonexistent") {
		t.Errorf("error = %q, want it to name the missing type", err)
	}
}

// TestContentTypeIDRejectsMismatchedResponse guards against version skew. DRF
// silently ignores unknown query params, so if NetBox renames the app_label
// or model filter, the endpoint returns an unfiltered page. Trusting
// results[0] would then hand back some other model's id (admin.logentry, say),
// which would be bulk-written into termination_type_id on cables.
func TestContentTypeIDRejectsMismatchedResponse(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{
			"filters ignored, unfiltered page returned",
			`{"count": 3, "results": [{"id": 1, "app_label": "admin", "model": "logentry"}, {"id": 2, "app_label": "auth", "model": "group"}, {"id": 42, "app_label": "dcim", "model": "interface"}]}`,
		},
		{
			"more than one result, first one matches",
			`{"count": 2, "results": [{"id": 42, "app_label": "dcim", "model": "interface"}, {"id": 7, "app_label": "dcim", "model": "site"}]}`,
		},
		{
			"single result with wrong app_label",
			`{"count": 1, "results": [{"id": 1, "app_label": "admin", "model": "interface"}]}`,
		},
		{
			"single result with wrong model",
			`{"count": 1, "results": [{"id": 1, "app_label": "dcim", "model": "logentry"}]}`,
		},
		{
			"single result missing app_label and model",
			`{"count": 1, "results": [{"id": 42}]}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tt.body))
			})
			c := mustClient(t, srv.URL, "nbt_k.v")

			got, err := c.ContentTypeID(context.Background(), "dcim", "interface")
			if err == nil {
				t.Fatalf("ContentTypeID succeeded with a mismatched response, got id %d", got)
			}
			var verr *ValidationError
			if !errors.As(err, &verr) {
				t.Errorf("error is %T, want *ValidationError: %v", err, err)
			}
			if !strings.Contains(err.Error(), "dcim.interface") {
				t.Errorf("error = %q, want it to name the requested type", err)
			}
		})
	}
}

func TestContentTypeIDMalformedResponses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		body string
	}{
		{"results key absent", `{"count": 0}`},
		{"results not an array", `{"results": "oops"}`},
		{"result element not an object", `{"results": [42]}`},
		{"id missing from result", `{"results": [{"app_label": "dcim", "model": "interface"}]}`},
		{"id not numeric", `{"results": [{"id": "abc", "app_label": "dcim", "model": "interface"}]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tt.body))
			})
			c := mustClient(t, srv.URL, "nbt_k.v")

			got, err := c.ContentTypeID(context.Background(), "dcim", "interface")
			if err == nil {
				t.Fatalf("ContentTypeID succeeded with a malformed response, got id %d", got)
			}
			if !errors.Is(err, ErrTurboBulk) {
				t.Errorf("error does not unwrap to ErrTurboBulk: %v", err)
			}
		})
	}
}
