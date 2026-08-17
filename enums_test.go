package turbobulk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/netboxlabs/netbox-turbobulk-go/internal/testutil"
)

// TestEnumOptionsReachTheWire pins that the typed options still produce the
// wire values the server expects. The types are held as fields on request and
// copied onto the form or body by the owning method, so this is the test that
// would catch that copy being dropped.
func TestEnumOptionsReachTheWire(t *testing.T) {
	t.Parallel()
	t.Run("load defaults and overrides", func(t *testing.T) {
		for _, tc := range []struct {
			name               string
			opts               []LoadOption
			wantMode           string
			wantValidationMode string
		}{
			{"defaults", nil, "insert", "auto"},
			{"overridden", []LoadOption{WithMode(ModeUpsert), WithValidationMode(ValidationModeFull)}, "upsert", "full"},
			{"explicit default", []LoadOption{WithMode(ModeInsert)}, "insert", "auto"},
			{"validation none", []LoadOption{WithValidationMode(ValidationModeNone)}, "insert", "none"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv, c := jobServer(t)
				dataPath := writeTempData(t, "rows.jsonl", "{}\n")

				if _, err := c.Load(context.Background(), "dcim.site", dataPath, tc.opts...); err != nil {
					t.Fatalf("Load: %v", err)
				}
				fields, _, _ := parseMultipart(t, srv.Requests()[0])
				if got := fields["mode"]; len(got) != 1 || got[0] != tc.wantMode {
					t.Errorf("form[mode] = %v, want [%s]", got, tc.wantMode)
				}
				if got := fields["validation_mode"]; len(got) != 1 || got[0] != tc.wantValidationMode {
					t.Errorf("form[validation_mode] = %v, want [%s]", got, tc.wantValidationMode)
				}
			})
		}
	})

	t.Run("export format", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			opts []ExportOption
			want string
		}{
			{"default", nil, "jsonl"},
			{"parquet", []ExportOption{WithFormat(FormatParquet)}, "parquet"},
			{"explicit jsonl", []ExportOption{WithFormat(FormatJSONL)}, "jsonl"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusAccepted)
					_, _ = w.Write([]byte(`{"job_id":"j1","status":"pending"}`))
				})
				c := mustClient(t, srv.URL, "nbt_k.v")

				if _, err := c.Export(context.Background(), "dcim.site",
					append(tc.opts, WithNoWait())...); err != nil {
					t.Fatalf("Export: %v", err)
				}
				var body map[string]any
				if err := json.Unmarshal(srv.Last(t).Body, &body); err != nil {
					t.Fatalf("decode request body: %v", err)
				}
				// A defined string type marshals as a JSON string, so the wire
				// value is unchanged by the type.
				if body["format"] != tc.want {
					t.Errorf("body[format] = %v, want %q", body["format"], tc.want)
				}
			})
		}
	})
}

// TestUnknownEnumValueRejected is the point of the exercise. A defined type does
// not catch a bad literal — an untyped string constant converts implicitly, so
// WithFormat("PARQUET") compiles — which is why the value is checked. Before
// this, a misspelled format produced a local filename with the wrong suffix and
// a server-side error instead of a clear client-side one.
func TestUnknownEnumValueRejected(t *testing.T) {
	t.Parallel()
	dataPath := writeTempData(t, "rows.jsonl", "{}\n")

	cases := []struct {
		name       string
		call       func(*Client) error
		wantOption string
		wantValues []string
	}{
		{"WithFormat", func(c *Client) error {
			_, err := c.Export(context.Background(), "dcim.site", WithFormat("PARQUET"))
			return err
		}, "WithFormat", []string{"jsonl", "parquet"}},
		{"WithMode", func(c *Client) error {
			_, err := c.Load(context.Background(), "dcim.site", dataPath, WithMode("upsertt"))
			return err
		}, "WithMode", []string{"insert", "upsert"}},
		{"WithValidationMode", func(c *Client) error {
			_, err := c.Load(context.Background(), "dcim.site", dataPath, WithValidationMode("Full"))
			return err
		}, "WithValidationMode", []string{"none", "auto", "full"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
				t.Errorf("server received %s %s, want no request at all", r.Method, r.URL.Path)
			})
			c := mustClient(t, srv.URL, "nbt_k.v")

			err := tc.call(c)

			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("error is %T, want *ValidationError: %v", err, err)
			}
			if !errors.Is(err, ErrTurboBulk) {
				t.Errorf("error does not unwrap to ErrTurboBulk: %v", err)
			}
			if !strings.Contains(err.Error(), tc.wantOption) {
				t.Errorf("error = %q, want it to name %s", err, tc.wantOption)
			}
			// The message must list the alternatives; a caller who mistyped a
			// value should not have to open the docs to find the right one.
			for _, v := range tc.wantValues {
				if !strings.Contains(err.Error(), v) {
					t.Errorf("error = %q, want it to list %q", err, v)
				}
			}
			if n := len(srv.Requests()); n != 0 {
				t.Errorf("sent %d requests, want 0 — validation must precede any I/O", n)
			}
		})
	}
}

func TestStatusPredicates(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status     Status
		isTerminal bool
		isFailure  bool
	}{
		{StatusPending, false, false},
		{StatusRunning, false, false},
		{StatusCompleted, true, false},
		{StatusErrored, true, true},
		{StatusFailed, true, true},
		// A status this client does not know must not be treated as terminal,
		// or a server that adds one would end a poll early and return a job
		// that is still running as if it were done.
		{Status("some_future_status"), false, false},
		{Status(""), false, false},
	}
	for _, tc := range cases {
		t.Run(string(tc.status), func(t *testing.T) {
			if got := tc.status.IsTerminal(); got != tc.isTerminal {
				t.Errorf("%q.IsTerminal() = %v, want %v", tc.status, got, tc.isTerminal)
			}
			if got := tc.status.IsFailure(); got != tc.isFailure {
				t.Errorf("%q.IsFailure() = %v, want %v", tc.status, got, tc.isFailure)
			}
		})
	}
}

// TestUnknownStatusDoesNotEndPolling is the predicate contract end-to-end: an
// unrecognized status must keep the poll running rather than matching a failure
// branch. The old switch enumerated "errored" and "failed", so it was already
// correct here; the predicates have to preserve that.
func TestUnknownStatusDoesNotEndPolling(t *testing.T) {
	t.Parallel()
	var calls int
	srv := testutil.NewServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls < 3 {
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"some_future_status"}`))
			return
		}
		_, _ = w.Write([]byte(`{"job_id":"j1","status":"completed"}`))
	})
	c := mustClient(t, srv.URL, "nbt_k.v")

	got, err := c.WaitForJob(context.Background(), "j1", WithPollInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("WaitForJob: %v", err)
	}
	if got.Status != StatusCompleted {
		t.Errorf("Status = %q, want %q", got.Status, StatusCompleted)
	}
	if calls < 3 {
		t.Errorf("polled %d times, want at least 3 — an unknown status ended the poll", calls)
	}
}

// TestUnknownStatusDecodesUnchanged pins that the client does not reject a
// status it has no constant for. Status is received, not sent, so the server is
// the authority on the set.
func TestUnknownStatusDecodesUnchanged(t *testing.T) {
	t.Parallel()
	var r JobResult
	if err := json.Unmarshal([]byte(`{"job_id":"x","status":"some_future_status"}`), &r); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if r.Status != Status("some_future_status") {
		t.Errorf("Status = %q, want it preserved verbatim", r.Status)
	}
}
