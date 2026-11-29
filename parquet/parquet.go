// Package parquet provides helpers for writing and reading Apache Parquet
// files in the shape TurboBulk expects, built on github.com/parquet-go/parquet-go.
//
// It lives in its own Go module so that the core client
// (github.com/netboxlabs/netbox-turbobulk-go) stays free of third-party
// dependencies. Import it only when you want to exchange Parquet rather than
// JSONL with TurboBulk:
//
//	import "github.com/netboxlabs/netbox-turbobulk-go/parquet"
//
//	type site struct {
//		Name   string   `parquet:"name"`
//		Slug   string   `parquet:"slug"`
//		Status string   `parquet:"status"`
//		Tags   []string `parquet:"_tags,list"`
//	}
//	err := parquet.WriteFile("sites.parquet", rows)
//
// Column names must match the TurboBulk JSONL/Parquet column names for the
// model (see Client.ModelSchema): foreign keys are "<field>_id", tags are the
// virtual "_tags" list column, and JSON fields such as custom_field_data are
// strings containing JSON. Parquet files are a good fit for very large loads
// and for exports consumed by analytics tooling; JSONL remains the simpler
// default.
package parquet

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	pq "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/compress/snappy"
	"github.com/parquet-go/parquet-go/compress/zstd"
)

// Snappy is the default compression codec and the one TurboBulk's own exports
// use. Pass it (or [Zstd]) to [WithCompression].
func Snappy() compress.Codec { return &snappy.Codec{} }

// Zstd trades CPU for smaller files than [Snappy].
func Zstd() compress.Codec { return &zstd.Codec{} }

// Option configures a [Writer].
type Option func(*writerConfig)

type writerConfig struct {
	codec        compress.Codec
	rowGroupRows int
}

// WithCompression sets the column compression codec. The default is Snappy.
func WithCompression(codec compress.Codec) Option {
	return func(c *writerConfig) { c.codec = codec }
}

// WithRowGroupRows sets the maximum rows per row group. A row group is
// flushed to the output as soon as it reaches this size, including in the
// middle of a large [Writer.Write] or [WriteFile] call, so it bounds the memory
// a write holds. Smaller groups bound memory for very wide rows; larger groups
// compress better. The default (50,000) suits typical NetBox models.
func WithRowGroupRows(n int) Option {
	return func(c *writerConfig) { c.rowGroupRows = n }
}

// Writer writes rows of type T to a Parquet file. T must be a struct whose
// exported fields carry `parquet:"<column>"` tags (or a map[string]any when a
// schema is supplied through parquet-go directly). Create one with [Create] or
// [NewWriter], call [Writer.Write] as often as needed, then [Writer.Close].
type Writer[T any] struct {
	w      *pq.GenericWriter[T]
	file   *os.File
	path   string
	rows   int64
	closed bool
}

// Create creates (or truncates) path and returns a Writer for it. Close must be
// called to finish the file; on failure the partial file is removed.
func Create[T any](path string, opts ...Option) (*Writer[T], error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("parquet: create %s: %w", path, err)
	}
	w := NewWriter[T](file, opts...)
	w.file = file
	w.path = path
	return w, nil
}

// NewWriter returns a Writer that streams a Parquet file to out. The caller
// owns out and must close it after [Writer.Close] returns.
func NewWriter[T any](out io.Writer, opts ...Option) *Writer[T] {
	cfg := writerConfig{codec: Snappy(), rowGroupRows: 50_000}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.rowGroupRows <= 0 {
		cfg.rowGroupRows = 50_000
	}
	if cfg.codec == nil {
		cfg.codec = Snappy()
	}
	return &Writer[T]{
		w: pq.NewGenericWriter[T](out, pq.Compression(cfg.codec), pq.MaxRowsPerRowGroup(int64(cfg.rowGroupRows))),
	}
}

// Write appends rows to the file.
func (w *Writer[T]) Write(rows ...T) error {
	if w.closed {
		return errors.New("parquet: write to closed writer")
	}
	if len(rows) == 0 {
		return nil
	}
	n, err := w.w.Write(rows)
	w.rows += int64(n)
	if err != nil {
		return fmt.Errorf("parquet: write rows: %w", err)
	}
	return nil
}

// Rows returns how many rows have been written so far.
func (w *Writer[T]) Rows() int64 { return w.rows }

// Close writes the Parquet footer and closes the underlying file when the
// Writer was created with [Create]. Calling Close twice is harmless.
func (w *Writer[T]) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	err := w.w.Close()
	if w.file != nil {
		if cerr := w.file.Close(); err == nil && cerr != nil {
			err = cerr
		}
		if err != nil {
			_ = os.Remove(w.path)
		}
	}
	if err != nil {
		return fmt.Errorf("parquet: close: %w", err)
	}
	return nil
}

// WriteFile writes rows to a new Parquet file at path. The file is written to
// a temporary sibling first and renamed into place, so a failure never leaves a
// truncated file at path.
func WriteFile[T any](path string, rows []T, opts ...Option) error {
	tmp := path + ".part"
	w, err := Create[T](tmp, opts...)
	if err != nil {
		return err
	}
	if err := w.Write(rows...); err != nil {
		_ = w.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := w.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("parquet: rename %s: %w", filepath.Base(tmp), err)
	}
	return nil
}

// Reader reads rows of type T from a Parquet file, such as a TurboBulk export.
type Reader[T any] struct {
	r    *pq.GenericReader[T]
	file *os.File
	rows int64
}

// Open opens the Parquet file at path for reading.
func Open[T any](path string) (*Reader[T], error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("parquet: open %s: %w", path, err)
	}
	r, err := NewReader[T](file)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	r.file = file
	return r, nil
}

// NewReader reads Parquet data from in, which must support random access
// (an *os.File, *bytes.Reader or *io.SectionReader). The caller owns in.
func NewReader[T any](in io.ReaderAt) (*Reader[T], error) {
	// Validate the footer up front: parquet-go opens lazily and would otherwise
	// surface a corrupt file as a panic on the first Read/NumRows call.
	size, err := sizeOf(in)
	if err != nil {
		return nil, err
	}
	if _, err := pq.OpenFile(in, size); err != nil {
		return nil, fmt.Errorf("parquet: open: %w", err)
	}
	return &Reader[T]{r: pq.NewGenericReader[T](in)}, nil
}

func sizeOf(in io.ReaderAt) (int64, error) {
	switch v := in.(type) {
	case interface{ Size() int64 }:
		return v.Size(), nil
	case interface{ Stat() (os.FileInfo, error) }:
		info, err := v.Stat()
		if err != nil {
			return 0, fmt.Errorf("parquet: stat: %w", err)
		}
		return info.Size(), nil
	}
	return 0, errors.New("parquet: input must be an *os.File, *bytes.Reader or *io.SectionReader")
}

// NumRows returns the total number of rows in the file.
func (r *Reader[T]) NumRows() int64 { return r.r.NumRows() }

// Read fills buf with the next rows and returns how many were read. It returns
// io.EOF once the file is exhausted; n may be non-zero alongside io.EOF.
func (r *Reader[T]) Read(buf []T) (n int, err error) {
	n, err = r.r.Read(buf)
	r.rows += int64(n)
	if err != nil && !errors.Is(err, io.EOF) {
		err = fmt.Errorf("parquet: read rows: %w", err)
	}
	return n, err
}

// Rows returns how many rows have been returned by Read so far.
func (r *Reader[T]) Rows() int64 { return r.rows }

// Close releases the reader and closes the file when opened with [Open].
func (r *Reader[T]) Close() error {
	err := r.r.Close()
	if r.file != nil {
		if cerr := r.file.Close(); err == nil {
			err = cerr
		}
	}
	return err
}

// ReadFile reads every row of the Parquet file at path. For files too large to
// hold in memory, use [Open] and iterate with [Reader.Read] instead.
func ReadFile[T any](path string) ([]T, error) {
	r, err := Open[T](path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Close() }()
	total := r.NumRows()
	out := make([]T, 0, total)
	buf := make([]T, 1024)
	for {
		n, err := r.Read(buf)
		out = append(out, buf[:n]...)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
	}
}
