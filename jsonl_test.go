package turbobulk

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

type sampleRow struct {
	Name  string         `json:"name"`
	Slug  string         `json:"slug"`
	Tags  []string       `json:"_tags,omitempty"`
	Extra map[string]any `json:"custom_field_data,omitempty"`
	HTML  string         `json:"html"`
}

func TestJSONLRoundTripPlainAndGzip(t *testing.T) {
	rows := []sampleRow{
		{Name: "a", Slug: "a", Tags: []string{"x"}, HTML: "<b>&</b>"},
		{Name: "b", Slug: "b", Extra: map[string]any{"k": "v"}},
	}
	for _, name := range []string{"rows.jsonl", "rows.jsonl.gz"} {
		path := filepath.Join(t.TempDir(), name)
		if err := WriteJSONL(path, rows); err != nil {
			t.Fatal(err)
		}
		raw, _ := os.ReadFile(path)
		if name == "rows.jsonl" {
			if !bytes.Contains(raw, []byte(`"html":"<b>&</b>"`)) {
				t.Errorf("HTML was escaped: %s", raw)
			}
			if bytes.Count(raw, []byte("\n")) != 2 {
				t.Errorf("expected 2 lines, got %q", raw)
			}
		} else if !bytes.HasPrefix(raw, gzipMagic) {
			t.Error("gz path not gzipped")
		}
		back, err := ReadJSONL[sampleRow](path)
		if err != nil {
			t.Fatal(err)
		}
		if len(back) != 2 || back[0].Tags[0] != "x" || back[1].Extra["k"] != "v" || back[0].HTML != "<b>&</b>" {
			t.Errorf("round trip = %+v", back)
		}
	}
}

func TestJSONLStreamingWriterAndReader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stream.jsonl.gz")
	w, err := CreateJSONL(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		if err := w.Encode(map[string]any{"i": i, "id": int64(9007199254740993)}); err != nil {
			t.Fatal(err)
		}
	}
	if w.Rows() != 1000 {
		t.Errorf("Rows = %d", w.Rows())
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Error("second Close must be a no-op")
	}
	if err := w.Encode(1); err == nil {
		t.Error("Encode after Close accepted")
	}

	r, err := OpenJSONL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var count int
	for {
		var row map[string]any
		err := r.Decode(&row)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			if n, ok := row["id"].(interface{ String() string }); !ok || n.String() != "9007199254740993" {
				t.Errorf("large id lost precision: %#v", row["id"])
			}
		}
		count++
	}
	if count != 1000 || r.Rows() != 1000 {
		t.Errorf("count = %d rows=%d", count, r.Rows())
	}
}

func TestJSONLWriterToArbitraryWriter(t *testing.T) {
	var buf bytes.Buffer
	w := NewJSONLWriter(&buf)
	w.Encode(map[string]int{"a": 1})
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "{\"a\":1}\n" {
		t.Errorf("got %q", buf.String())
	}
	r, err := NewJSONLReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]int
	if err := r.Decode(&m); err != nil || m["a"] != 1 {
		t.Errorf("decode: %v %v", m, err)
	}
	if err := r.Decode(&m); !errors.Is(err, io.EOF) {
		t.Errorf("expected EOF, got %v", err)
	}
	// Empty input is fine.
	if _, err := NewJSONLReader(bytes.NewReader(nil)); err != nil {
		t.Errorf("empty reader: %v", err)
	}
}

func TestJSONLErrors(t *testing.T) {
	if _, err := OpenJSONL(filepath.Join(t.TempDir(), "missing.jsonl")); err == nil || !errors.Is(err, ErrTurboBulk) {
		t.Errorf("missing file: %v", err)
	}
	path := filepath.Join(t.TempDir(), "bad.jsonl")
	os.WriteFile(path, []byte("{\"a\":1}\nnot json\n"), 0o644)
	_, err := ReadJSONL[map[string]any](path)
	if err == nil || !errors.Is(err, ErrTurboBulk) {
		t.Errorf("malformed: %v", err)
	}
	if _, err := CreateJSONL(filepath.Join(t.TempDir(), "no", "dir", "x.jsonl")); err == nil {
		t.Error("missing directory accepted")
	}
}
