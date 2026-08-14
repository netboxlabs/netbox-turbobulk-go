package jsonlutil

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCreateAndReadGzipped(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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

// TestReadAndRowCountHandleLinesBeyondScannerDefault pins the requirement
// that a single JSONL line larger than bufio.Scanner's 64KB default must
// still be read intact, not truncated. Without an explicit sc.Buffer() call
// before the first Scan(), this would fail with "token too long" — or worse,
// silently regress if someone swaps in a bare bufio.NewScanner(r).
func TestReadAndRowCountHandleLinesBeyondScannerDefault(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "big.jsonl")
	big := strings.Repeat("x", 200*1024) // 200KB, well past the 64KB default
	rows := []map[string]any{
		{"name": "before"},
		{"blob": big},
		{"name": "after"},
	}
	if err := Create(rows, path, false); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("read %d rows, want 3", len(got))
	}
	gotBlob, ok := got[1]["blob"].(string)
	if !ok || gotBlob != big {
		t.Errorf("large field did not survive intact: got len %d, want len %d", len(gotBlob), len(big))
	}

	n, err := RowCount(path)
	if err != nil {
		t.Fatalf("RowCount: %v", err)
	}
	if n != 3 {
		t.Errorf("RowCount = %d, want 3", n)
	}
}

// TestReadAndRowCountRejectLineBeyondCap pins the other side of the same
// requirement: a line beyond maxLineSize must fail loudly, with an error
// naming the file, rather than silently truncating. Both Read and RowCount
// construct their own scanner, so both are covered independently.
func TestReadAndRowCountRejectLineBeyondCap(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "toobig.jsonl")
	huge := strings.Repeat("y", 17*1024*1024) // exceeds the 16MB cap
	line := `{"blob":"` + huge + `"}` + "\n"
	if err := writeRaw(path, line); err != nil {
		t.Fatalf("writeRaw: %v", err)
	}

	if _, err := Read(path); err == nil {
		t.Error("Read: want error for a line beyond the cap, got nil")
	} else if !strings.Contains(err.Error(), path) {
		t.Errorf("Read error does not mention the file: %v", err)
	}

	if _, err := RowCount(path); err == nil {
		t.Error("RowCount: want error for a line beyond the cap, got nil")
	} else if !strings.Contains(err.Error(), path) {
		t.Errorf("RowCount error does not mention the file: %v", err)
	}
}
