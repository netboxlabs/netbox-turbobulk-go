package jsonlutil

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCreateAndReadGzipped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sites.jsonl.gz")
	rows := []map[string]any{
		{"name": "site-1", "slug": "site-1", "status": "active"},
		{"name": "site-2", "slug": "site-2", "status": "planned"},
	}

	if err := Create(rows, path, true); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("read %d rows, want 2", len(got))
	}
	if got[0]["name"] != "site-1" || got[1]["status"] != "planned" {
		t.Errorf("round-trip mismatch: %+v", got)
	}
}

func TestCreateAndReadPlain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sites.jsonl")
	rows := []map[string]any{{"name": "site-1"}}

	if err := Create(rows, path, false); err != nil {
		t.Fatalf("Create: %v", err)
	}
	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 1 || got[0]["name"] != "site-1" {
		t.Errorf("round-trip mismatch: %+v", got)
	}
}

func TestReadDetectsGzipByMagicBytesNotExtension(t *testing.T) {
	// A gzipped file named .jsonl must still be read correctly. Example 03
	// relies on this, since exports arrive gzipped under varying names.
	path := filepath.Join(t.TempDir(), "misleading.jsonl")
	if err := Create([]map[string]any{{"n": 1.0}}, path, true); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 1 || got[0]["n"] != 1.0 {
		t.Errorf("gzip was not detected by magic bytes: %+v", got)
	}
}

func TestRowCount(t *testing.T) {
	path := filepath.Join(t.TempDir(), "r.jsonl.gz")
	rows := make([]map[string]any, 17)
	for i := range rows {
		rows[i] = map[string]any{"i": i}
	}
	if err := Create(rows, path, true); err != nil {
		t.Fatalf("Create: %v", err)
	}

	n, err := RowCount(path)
	if err != nil {
		t.Fatalf("RowCount: %v", err)
	}
	if n != 17 {
		t.Errorf("RowCount = %d, want 17", n)
	}
}

func TestCreatePK(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ids.jsonl.gz")
	if err := CreatePK([]int{1, 2, 3}, path, true); err != nil {
		t.Fatalf("CreatePK: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("read %d rows, want 3", len(got))
	}
	if got[0]["id"] != 1.0 {
		t.Errorf("rows[0][id] = %v, want 1", got[0]["id"])
	}
	if len(got[0]) != 1 {
		t.Errorf("rows[0] has %d keys, want only id", len(got[0]))
	}
}

func TestCreateStreaming(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stream.jsonl.gz")

	seq := func(yield func(map[string]any) bool) {
		for i := range 100 {
			if !yield(map[string]any{"i": i}) {
				return
			}
		}
	}

	if err := CreateStreaming(seq, path, true); err != nil {
		t.Fatalf("CreateStreaming: %v", err)
	}
	n, err := RowCount(path)
	if err != nil {
		t.Fatalf("RowCount: %v", err)
	}
	if n != 100 {
		t.Errorf("RowCount = %d, want 100", n)
	}
}

func TestReadSkipsBlankLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "blanks.jsonl")
	if err := writeRaw(path, "{\"a\":1}\n\n\n{\"a\":2}\n"); err != nil {
		t.Fatalf("writeRaw: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 2 {
		t.Errorf("read %d rows, want 2 (blank lines must be skipped)", len(got))
	}
}

func writeRaw(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o600)
}
