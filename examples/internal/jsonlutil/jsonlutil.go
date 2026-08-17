// Package jsonlutil reads and writes JSON Lines files, optionally gzipped.
//
// JSONL is TurboBulk's default data format: one JSON object per line, with
// gzip compression recommended for anything sizeable.
package jsonlutil

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"os"
)

// maxLineSize bounds how large a single JSONL line may grow when Read or
// RowCount scan it. NetBox rows carrying large custom-field JSON can exceed
// bufio.Scanner's 64KB default, so this raises the ceiling generously while
// still bounding per-line memory use.
const maxLineSize = 16 * 1024 * 1024

// Create writes rows to path, one JSON object per line, gzipping the output
// when compress is true. The caller supplies the complete destination
// filename including extension; unlike the Python original, Create does not
// rewrite the path's suffix.
func Create(rows []map[string]any, path string, compress bool) error {
	return CreateStreaming(func(yield func(map[string]any) bool) {
		for _, r := range rows {
			if !yield(r) {
				return
			}
		}
	}, path, compress)
}

// CreatePK writes a file containing only an "id" column for each id, the
// shape bulk delete expects.
func CreatePK(ids []int, path string, compress bool) error {
	return CreateStreaming(func(yield func(map[string]any) bool) {
		for _, id := range ids {
			if !yield(map[string]any{"id": id}) {
				return
			}
		}
	}, path, compress)
}

// CreateStreaming writes rows pulled from seq to path without holding them
// all in memory, which matters for the examples that generate up to a
// million rows. It gzips the output when compress is true.
func CreateStreaming(seq iter.Seq[map[string]any], path string, compress bool) error {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	// A write failure surfaces from the flush, the gzip close, or the Sync
	// below, all of which are checked, so by the time this runs there is no
	// unreported error left for it to find.
	defer func() { _ = f.Close() }()

	var w io.Writer = f
	var gz *gzip.Writer
	if compress {
		gz = gzip.NewWriter(f)
		w = gz
	}
	buf := bufio.NewWriterSize(w, 1<<16)

	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false) // keep URLs and free-text fields human-readable; still valid JSON either way
	for row := range seq {
		// Encode appends its own newline, which is exactly the JSONL framing.
		if err := enc.Encode(row); err != nil {
			return fmt.Errorf("encode row: %w", err)
		}
	}

	if err := buf.Flush(); err != nil {
		return fmt.Errorf("flush %s: %w", path, err)
	}
	if gz != nil {
		if err := gz.Close(); err != nil {
			return fmt.Errorf("close gzip %s: %w", path, err)
		}
	}
	return f.Sync()
}

// Read loads every row from path. Gzip is detected from the file's leading
// magic bytes rather than its extension, because exports arrive compressed
// under a variety of names. Blank lines are skipped rather than treated as
// errors.
func Read(path string) ([]map[string]any, error) {
	f, r, err := openMaybeGzip(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	var rows []map[string]any
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), maxLineSize)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var row map[string]any
		if err := json.Unmarshal(line, &row); err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
		rows = append(rows, row)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return rows, nil
}

// RowCount counts the non-blank lines in path without decoding them, which
// is enough to report progress for large files. Gzip is detected the same
// way Read detects it.
func RowCount(path string) (int, error) {
	f, r, err := openMaybeGzip(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()

	n := 0
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), maxLineSize)
	for sc.Scan() {
		if len(bytes.TrimSpace(sc.Bytes())) > 0 {
			n++
		}
	}
	if err := sc.Err(); err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	return n, nil
}

// openMaybeGzip opens path and returns a reader that transparently
// decompresses it if its leading bytes are the gzip magic number. The
// caller is responsible for closing the returned file.
func openMaybeGzip(path string) (*os.File, io.Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, fmt.Errorf("open %s: %w", path, err)
	}

	magic := make([]byte, 2)
	n, _ := io.ReadFull(f, magic)
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("seek %s: %w", path, err)
	}

	if n == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(f)
		if err != nil {
			_ = f.Close()
			return nil, nil, fmt.Errorf("gunzip %s: %w", path, err)
		}
		return f, gz, nil
	}
	return f, f, nil
}
