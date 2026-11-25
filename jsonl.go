package turbobulk

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
)

// gzipMagic is the two-byte header that identifies a gzip stream.
var gzipMagic = []byte{0x1f, 0x8b}

// JSONLWriter writes JSON Lines — one JSON object per line — the format
// TurboBulk loads accept. HTML escaping is disabled so values pass through
// unchanged.
type JSONLWriter struct {
	encoder *json.Encoder
	buffer  *bufio.Writer
	gzip    *gzip.Writer
	file    *os.File
	rows    int64
	closed  bool
}

// CreateJSONL creates a JSONL file at path. When path ends in ".gz" the output
// is gzip-compressed, which is what the loader expects for large files.
//
//	w, err := turbobulk.CreateJSONL("sites.jsonl.gz")
//	if err != nil {
//		return err
//	}
//	defer w.Close()
//	for _, site := range sites {
//		if err := w.Encode(site); err != nil {
//			return err
//		}
//	}
//	return w.Close()
func CreateJSONL(path string) (*JSONLWriter, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, wrapErrorf(err, "creating %s", path)
	}
	w := &JSONLWriter{file: file}
	var sink io.Writer = file
	if strings.HasSuffix(strings.ToLower(path), ".gz") {
		w.gzip = gzip.NewWriter(file)
		sink = w.gzip
	}
	w.buffer = bufio.NewWriterSize(sink, 1<<16)
	w.encoder = json.NewEncoder(w.buffer)
	w.encoder.SetEscapeHTML(false)
	return w, nil
}

// NewJSONLWriter writes JSONL to an arbitrary destination. The caller owns any
// compression and the closing of w; [JSONLWriter.Close] only flushes.
func NewJSONLWriter(w io.Writer) *JSONLWriter {
	writer := &JSONLWriter{buffer: bufio.NewWriterSize(w, 1<<16)}
	writer.encoder = json.NewEncoder(writer.buffer)
	writer.encoder.SetEscapeHTML(false)
	return writer
}

// Encode writes one row. Structs, maps, and anything else json.Marshal accepts
// are valid; each row becomes a single line. Foreign keys must be written with
// the _id suffix and tags in the _tags column.
func (w *JSONLWriter) Encode(row any) error {
	if w.closed {
		return errorf("JSONL writer is closed")
	}
	if err := w.encoder.Encode(row); err != nil {
		return wrapErrorf(err, "encoding JSONL row %d", w.rows+1)
	}
	w.rows++
	return nil
}

// Rows returns how many rows have been written.
func (w *JSONLWriter) Rows() int64 { return w.rows }

// Close flushes buffered data and closes the underlying file when the writer
// created one. It is safe to call more than once.
func (w *JSONLWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	// Every stage runs even when an earlier one fails, so a flush error never
	// leaks the file descriptor; the errors are reported together.
	var errs []error
	if err := w.buffer.Flush(); err != nil {
		errs = append(errs, wrapErrorf(err, "flushing JSONL output"))
	}
	if w.gzip != nil {
		if err := w.gzip.Close(); err != nil {
			errs = append(errs, wrapErrorf(err, "finishing gzip stream"))
		}
	}
	if w.file != nil {
		if err := w.file.Close(); err != nil {
			errs = append(errs, wrapErrorf(err, "closing %s", w.file.Name()))
		}
	}
	return errors.Join(errs...)
}

// WriteJSONL writes rows to a JSONL file in one call, gzipping when path ends
// in ".gz".
func WriteJSONL[T any](path string, rows []T) error {
	writer, err := CreateJSONL(path)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := writer.Encode(row); err != nil {
			_ = writer.Close()
			return err
		}
	}
	return writer.Close()
}

// JSONLReader reads JSON Lines, transparently decompressing gzipped input. It
// reads the files [Client.Export] produces.
type JSONLReader struct {
	decoder *json.Decoder
	closers []io.Closer
	rows    int64
}

// OpenJSONL opens a JSONL file for reading, detecting gzip compression from the
// file contents rather than the name.
//
//	r, err := turbobulk.OpenJSONL(result.Path)
//	if err != nil {
//		return err
//	}
//	defer r.Close()
//	for {
//		var device Device
//		if err := r.Decode(&device); errors.Is(err, io.EOF) {
//			break
//		} else if err != nil {
//			return err
//		}
//	}
func OpenJSONL(path string) (*JSONLReader, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, wrapErrorf(err, "opening %s", path)
	}
	reader, err := NewJSONLReader(file)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	reader.closers = append(reader.closers, file)
	return reader, nil
}

// NewJSONLReader reads JSONL from r, detecting and decompressing gzip input.
func NewJSONLReader(r io.Reader) (*JSONLReader, error) {
	buffered := bufio.NewReaderSize(r, 1<<16)
	header, err := buffered.Peek(2)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
		return nil, wrapErrorf(err, "reading JSONL input")
	}
	var source io.Reader = buffered
	reader := &JSONLReader{}
	if bytes.Equal(header, gzipMagic) {
		gz, err := gzip.NewReader(buffered)
		if err != nil {
			return nil, wrapErrorf(err, "opening gzip stream")
		}
		reader.closers = append(reader.closers, gz)
		source = gz
	}
	reader.decoder = json.NewDecoder(source)
	reader.decoder.UseNumber()
	return reader, nil
}

// Decode reads the next row into row, returning io.EOF at end of input.
// Numbers decode as json.Number into interface{} targets so large IDs survive.
func (r *JSONLReader) Decode(row any) error {
	err := r.decoder.Decode(row)
	if errors.Is(err, io.EOF) {
		return io.EOF
	}
	if err != nil {
		return wrapErrorf(err, "decoding JSONL row %d", r.rows+1)
	}
	r.rows++
	return nil
}

// Rows returns how many rows have been read so far.
func (r *JSONLReader) Rows() int64 { return r.rows }

// Close releases the gzip reader and, for [OpenJSONL], the file.
func (r *JSONLReader) Close() error {
	var firstErr error
	for i := len(r.closers) - 1; i >= 0; i-- {
		if err := r.closers[i].Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	r.closers = nil
	if firstErr != nil {
		return wrapErrorf(firstErr, "closing JSONL reader")
	}
	return nil
}

// ReadJSONL reads an entire JSONL file into a slice.
func ReadJSONL[T any](path string) ([]T, error) {
	reader, err := OpenJSONL(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()

	var rows []T
	for {
		var row T
		err := reader.Decode(&row)
		if errors.Is(err, io.EOF) {
			return rows, nil
		}
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
}
