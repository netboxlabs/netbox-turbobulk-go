package turbobulk

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/netboxlabs/turbobulk/internal/testutil"
)

func TestRESTGetNormalizesEndpointAndParams(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"count":1,"results":[{"id":1}]}`))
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
	var srvURL string
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		offset := r.URL.Query().Get("offset")
		switch offset {
		case "", "0":
			fmt.Fprintf(w, `{"results":[{"id":1},{"id":2}],"next":%q}`,
				srvURL+"/api/dcim/sites/?limit=1000&offset=1000")
		case "1000":
			fmt.Fprintf(w, `{"results":[{"id":3}],"next":null}`)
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
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"results":[{"id":1}],"next":""}`))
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

func TestContentTypeIDReturnsFirstMatch(t *testing.T) {
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"results":[{"id":42,"app_label":"dcim","model":"interface"}]}`))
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
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"results":[]}`))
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
