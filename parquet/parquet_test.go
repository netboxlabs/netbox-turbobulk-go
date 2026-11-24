package parquet

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

type siteRow struct {
	Name        string   `parquet:"name"`
	Slug        string   `parquet:"slug"`
	Status      string   `parquet:"status"`
	Description string   `parquet:"description"`
	RegionID    *int64   `parquet:"region_id,optional"`
	Tags        []string `parquet:"_tags,list"`
	CustomField string   `parquet:"custom_field_data"`
}

func sampleRows(n int) []siteRow {
	rows := make([]siteRow, n)
	for i := range rows {
		rows[i] = siteRow{Name: "s", Slug: "s", Status: "active", Tags: []string{"a", "b"}, CustomField: `{"k":1}`}
		if i%2 == 0 {
			v := int64(i)
			rows[i].RegionID = &v
		}
	}
	return rows
}

func TestWriteFileReadFileRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sites.parquet")
	rows := sampleRows(1500)
	if err := WriteFile(path, rows, WithCompression(Zstd), WithRowGroupRows(400)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + ".part"); !errors.Is(err, os.ErrNotExist) {
		t.Error(".part left behind")
	}
	back, err := ReadFile[siteRow](path)
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != len(rows) || back[1].RegionID != nil || *back[2].RegionID != 2 || len(back[0].Tags) != 2 || back[0].CustomField != `{"k":1}` {
		t.Fatalf("round trip mismatch: n=%d row1=%+v row2=%+v", len(back), back[1], back[2])
	}
}

func TestStreamingWriterAndReader(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter[siteRow](&buf)
	for i := 0; i < 10; i++ {
		if err := w.Write(sampleRows(3)...); err != nil {
			t.Fatal(err)
		}
	}
	if w.Rows() != 30 {
		t.Errorf("Rows = %d", w.Rows())
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Error("double close")
	}
	if err := w.Write(siteRow{}); err == nil {
		t.Error("write after close accepted")
	}
	r, err := NewReader[siteRow](bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if r.NumRows() != 30 {
		t.Errorf("NumRows = %d", r.NumRows())
	}
	var total int
	chunk := make([]siteRow, 7)
	for {
		n, err := r.Read(chunk)
		total += n
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if total != 30 || r.Rows() != 30 {
		t.Errorf("total = %d rows=%d", total, r.Rows())
	}
	r.Close()
}

func TestErrors(t *testing.T) {
	if _, err := Open[siteRow](filepath.Join(t.TempDir(), "missing.parquet")); err == nil {
		t.Error("missing file accepted")
	}
	bad := filepath.Join(t.TempDir(), "bad.parquet")
	os.WriteFile(bad, []byte("this is not parquet"), 0o644)
	if _, err := ReadFile[siteRow](bad); err == nil {
		t.Error("garbage accepted")
	}
	if err := WriteFile(filepath.Join(t.TempDir(), "no", "dir.parquet"), sampleRows(1)); err == nil {
		t.Error("missing directory accepted")
	}
}
