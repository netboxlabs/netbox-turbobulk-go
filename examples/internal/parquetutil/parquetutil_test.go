package parquetutil

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestCreateAndReadRoundTrip(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "sites.parquet")
	cols := map[string][]any{
		"name":   {"site-1", "site-2", "site-3"},
		"count":  {int64(1), int64(2), int64(3)},
		"ratio":  {1.5, 2.5, 3.5},
		"active": {true, false, true},
	}

	if err := Create(cols, path); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	for name, want := range cols {
		gotCol, ok := got[name]
		if !ok {
			t.Errorf("column %q missing", name)
			continue
		}
		if len(gotCol) != len(want) {
			t.Errorf("column %q has %d values, want %d", name, len(gotCol), len(want))
			continue
		}
		for i := range want {
			if gotCol[i] != want[i] {
				t.Errorf("column %q[%d] = %#v, want %#v", name, i, gotCol[i], want[i])
			}
		}
	}
}

// A Go zero value must survive the round trip. With parquet.Optional nodes,
// false would come back as nil.
func TestZeroValuesSurviveRoundTrip(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "zeros.parquet")
	cols := map[string][]any{
		"flag": {false, true, false},
		"n":    {int64(0), int64(5), int64(0)},
		"s":    {"", "x", ""},
		"f":    {0.0, 1.0, 0.0},
	}

	if err := Create(cols, path); err != nil {
		t.Fatalf("Create: %v", err)
	}
	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}

	if got["flag"][0] != false || got["flag"][2] != false {
		t.Errorf("false round-tripped as %#v (must not become nil)", got["flag"])
	}
	if got["n"][0] != int64(0) {
		t.Errorf("int64(0) round-tripped as %#v", got["n"][0])
	}
	if got["s"][0] != "" {
		t.Errorf("empty string round-tripped as %#v", got["s"][0])
	}
	if got["f"][0] != 0.0 {
		t.Errorf("0.0 round-tripped as %#v", got["f"][0])
	}
}

func TestRowCountReadsMetadataOnly(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "c.parquet")
	ids := make([]any, 250)
	for i := range ids {
		ids[i] = int64(i)
	}
	if err := Create(map[string][]any{"id": ids}, path); err != nil {
		t.Fatalf("Create: %v", err)
	}

	n, err := RowCount(path)
	if err != nil {
		t.Fatalf("RowCount: %v", err)
	}
	if n != 250 {
		t.Errorf("RowCount = %d, want 250", n)
	}
}

func TestCreatePK(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "ids.parquet")
	if err := CreatePK([]int{10, 20, 30}, path); err != nil {
		t.Fatalf("CreatePK: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d columns, want only id", len(got))
	}
	if got["id"][0] != int64(10) {
		t.Errorf("id[0] = %#v, want int64(10)", got["id"][0])
	}
}

func TestMerge(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	a := filepath.Join(dir, "a.parquet")
	b := filepath.Join(dir, "b.parquet")
	out := filepath.Join(dir, "merged.parquet")

	if err := Create(map[string][]any{"id": {int64(1), int64(2)}}, a); err != nil {
		t.Fatalf("Create a: %v", err)
	}
	if err := Create(map[string][]any{"id": {int64(3)}}, b); err != nil {
		t.Fatalf("Create b: %v", err)
	}

	if err := Merge([]string{a, b}, out); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	n, err := RowCount(out)
	if err != nil {
		t.Fatalf("RowCount: %v", err)
	}
	if n != 3 {
		t.Errorf("merged RowCount = %d, want 3", n)
	}
}

func TestCreateRejectsRaggedColumns(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "ragged.parquet")
	err := Create(map[string][]any{
		"a": {int64(1), int64(2)},
		"b": {int64(1)},
	}, path)
	if err == nil {
		t.Fatal("Create accepted columns of differing lengths")
	}
}

func TestCreateRejectsEmptyInput(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "empty.parquet")
	if err := Create(map[string][]any{}, path); err == nil {
		t.Fatal("Create accepted an empty column map")
	}
}

func TestSchemaHelpersNameExpectedColumns(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		got  []string
		want []string
	}{
		{"site", SchemaSite(), []string{"name", "slug", "status", "facility", "description"}},
		{"device", SchemaDevice(), []string{
			"name", "device_type_id", "role_id", "site_id", "rack_id",
			"position", "face", "status", "serial", "asset_tag", "custom_field_data",
		}},
		{"interface", SchemaInterface(), []string{"device_id", "name", "type", "enabled", "description"}},
		{"cable", SchemaCable(), []string{"type", "status", "label", "color", "length", "length_unit"}},
		{"cableTermination", SchemaCableTermination(), []string{
			"cable_id", "cable_end",
			"termination_type_id", "termination_id",
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if len(tc.got) != len(tc.want) {
				t.Fatalf("got %v, want %v", tc.got, tc.want)
			}
			for i := range tc.want {
				if tc.got[i] != tc.want[i] {
					t.Errorf("[%d] = %q, want %q", i, tc.got[i], tc.want[i])
				}
			}
		})
	}
}

// TestReadReturnsErrorOnCorruptData proves that Read distinguishes a genuine
// mid-read decode error from a clean end of row group. Flipping bits well
// inside a data page (never touching the trailing footer, which is what
// parquet.OpenFile parses to locate row groups in the first place) corrupts
// a page's CRC32 checksum, so decoding that page must fail with a real error
// — not a short, silently-partial result and a nil error, and not io.EOF.
func TestReadReturnsErrorOnCorruptData(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "corrupt.parquet")

	// Enough rows of a long-ish string that the column occupies many pages,
	// so the corrupted region below reliably lands inside page data rather
	// than in the small footer at the tail of the file.
	n := 2000
	vals := make([]any, n)
	for i := range vals {
		vals[i] = fmt.Sprintf("row-%06d-padding-to-give-the-page-body-real-size", i)
	}
	if err := Create(map[string][]any{"s": vals}, path); err != nil {
		t.Fatalf("Create: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	// Flip 64 bytes starting a third of the way into the file. For this
	// file size the footer is a few hundred bytes at most, so this offset is
	// deep inside the data pages, not the footer.
	start := len(data) / 3
	for i := start; i < start+64; i++ {
		data[i] ^= 0xFF
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	got, err := Read(path)
	if err == nil {
		t.Fatalf("Read returned a nil error for a corrupted file (got %d rows in column %q); "+
			"a decode error must not be swallowed into a partial result", len(got["s"]), "s")
	}
	if errors.Is(err, io.EOF) {
		t.Fatalf("Read's error was io.EOF, not a genuine decode error: %v", err)
	}
	t.Logf("Read correctly reported a decode error: %v", err)
}
