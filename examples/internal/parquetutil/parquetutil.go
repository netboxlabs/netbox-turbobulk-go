// Package parquetutil reads and writes Parquet files using column-oriented
// maps, mirroring the shape PyArrow's pa.table(dict) accepts.
//
// Parquet is TurboBulk's fastest input format for large datasets. JSONL is
// easier to produce and debug; see the jsonlutil package.
package parquetutil

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/parquet-go/parquet-go"
)

// Create writes a Parquet file from column-oriented data. Every column must
// have the same number of values, and each column's values must share one Go
// type among string, int64, float64, and bool.
//
// Columns are written in alphabetical order, because the underlying schema is
// a map. Column order does not affect TurboBulk, which matches by name.
func Create(cols map[string][]any, path string) error {
	names, n, err := validate(cols)
	if err != nil {
		return err
	}

	group := parquet.Group{}
	for _, name := range names {
		node, err := nodeFor(cols[name][0])
		if err != nil {
			return fmt.Errorf("column %q: %w", name, err)
		}
		group[name] = node
	}
	schema := parquet.NewSchema("row", group)

	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	// The parquet writer's Close below is what flushes the footer into f, and
	// that one is checked, so a write failure is already reported by the time
	// this runs.
	defer func() { _ = f.Close() }()

	w := parquet.NewGenericWriter[map[string]any](f, schema)
	rows := make([]map[string]any, n)
	for i := range n {
		row := make(map[string]any, len(names))
		for _, name := range names {
			row[name] = normalize(cols[name][i])
		}
		rows[i] = row
	}
	if _, err := w.Write(rows); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("close %s: %w", path, err)
	}
	return nil
}

// CreatePK writes a Parquet file containing only an "id" column, the shape
// bulk delete expects.
func CreatePK(ids []int, path string) error {
	vals := make([]any, len(ids))
	for i, id := range ids {
		vals[i] = int64(id)
	}
	return Create(map[string][]any{"id": vals}, path)
}

// Read loads a Parquet file into column-oriented data.
func Read(path string) (map[string][]any, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	st, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", path, err)
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}

	fields := pf.Schema().Fields()
	names := make([]string, len(fields))
	for i, fl := range fields {
		names[i] = fl.Name()
	}

	out := make(map[string][]any, len(names))
	for _, name := range names {
		out[name] = nil
	}

	buf := make([]parquet.Row, 256)
	for _, rg := range pf.RowGroups() {
		rr := parquet.NewRowGroupRowReader(rg)
		for {
			n, err := rr.ReadRows(buf)
			// ReadRows legitimately returns n>0 together with io.EOF on a row
			// group's final batch, so the rows read must be processed before
			// the error is inspected.
			for _, row := range buf[:n] {
				for _, v := range row {
					idx := v.Column()
					if idx < 0 || idx >= len(names) {
						continue
					}
					out[names[idx]] = append(out[names[idx]], goValue(v))
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				// A genuine I/O or decode error (truncated file, corrupt
				// page, disk error) must not be mistaken for a clean end of
				// row group: returning nil here would silently hand the
				// caller a partial result.
				_ = rr.Close()
				return nil, fmt.Errorf("read %s: %w", path, err)
			}
		}
		if err := rr.Close(); err != nil {
			return nil, fmt.Errorf("close %s: %w", path, err)
		}
	}
	return out, nil
}

// RowCount returns the number of rows from the file's metadata, without
// scanning the data pages.
func RowCount(path string) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("open %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	st, err := f.Stat()
	if err != nil {
		return 0, fmt.Errorf("stat %s: %w", path, err)
	}
	pf, err := parquet.OpenFile(f, st.Size())
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	return int(pf.NumRows()), nil
}

// Merge concatenates several Parquet files that share a schema into one.
func Merge(inputs []string, output string) error {
	if len(inputs) == 0 {
		return fmt.Errorf("parquetutil: no input files to merge")
	}
	merged := map[string][]any{}
	for _, in := range inputs {
		cols, err := Read(in)
		if err != nil {
			return err
		}
		for name, vals := range cols {
			merged[name] = append(merged[name], vals...)
		}
	}
	return Create(merged, output)
}

// validate checks that the column map is non-empty and rectangular, returning
// the sorted column names and the row count.
func validate(cols map[string][]any) ([]string, int, error) {
	if len(cols) == 0 {
		return nil, 0, fmt.Errorf("parquetutil: no columns supplied")
	}
	names := make([]string, 0, len(cols))
	for name := range cols {
		names = append(names, name)
	}
	sort.Strings(names)

	n := len(cols[names[0]])
	if n == 0 {
		return nil, 0, fmt.Errorf("parquetutil: column %q has no values", names[0])
	}
	for _, name := range names {
		if len(cols[name]) != n {
			return nil, 0, fmt.Errorf(
				"parquetutil: column %q has %d values, but %q has %d — all columns must be the same length",
				name, len(cols[name]), names[0], n)
		}
	}
	return names, n, nil
}

// nodeFor picks a required Parquet node for a Go value.
//
// Required, never parquet.Optional: with an optional node a Go zero value is
// written as null, so false would read back as nil.
func nodeFor(v any) (parquet.Node, error) {
	switch v.(type) {
	case string:
		return parquet.String(), nil
	case int64:
		return parquet.Int(64), nil
	case int:
		return parquet.Int(64), nil
	case float64:
		return parquet.Leaf(parquet.DoubleType), nil
	case bool:
		return parquet.Leaf(parquet.BooleanType), nil
	default:
		return nil, fmt.Errorf("unsupported type %T (use string, int64, float64, or bool)", v)
	}
}

// normalize widens an int to the int64 the schema declares, so callers can
// pass either.
func normalize(v any) any {
	if i, ok := v.(int); ok {
		return int64(i)
	}
	return v
}

// goValue converts a Parquet value back to a Go value.
func goValue(v parquet.Value) any {
	if v.IsNull() {
		return nil
	}
	switch v.Kind() {
	case parquet.Boolean:
		return v.Boolean()
	case parquet.Int32:
		return int64(v.Int32())
	case parquet.Int64:
		return v.Int64()
	case parquet.Float:
		return float64(v.Float())
	case parquet.Double:
		return v.Double()
	default:
		return v.String()
	}
}

// Column-name helpers for common NetBox models. Foreign-key columns carry the
// _id suffix TurboBulk requires.

// SchemaSite returns the column names for dcim.site.
func SchemaSite() []string {
	return []string{"name", "slug", "status", "facility", "description"}
}

// SchemaDevice returns the column names for dcim.device.
func SchemaDevice() []string {
	return []string{
		"name", "device_type_id", "role_id", "site_id", "rack_id",
		"position", "face", "status", "serial", "asset_tag", "custom_field_data",
	}
}

// SchemaInterface returns the column names for dcim.interface.
func SchemaInterface() []string {
	return []string{"device_id", "name", "type", "enabled", "description"}
}

// SchemaCable returns the column names for dcim.cable.
func SchemaCable() []string {
	return []string{"type", "status", "label", "color", "length", "length_unit"}
}

// SchemaCableTermination returns the column names for dcim.cabletermination.
func SchemaCableTermination() []string {
	return []string{"cable_id", "cable_end", "termination_type_id", "termination_id"}
}
