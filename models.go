package turbobulk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
)

// Model is the summary entry returned by [Client.Models].
type Model struct {
	AppLabel             string `json:"app_label"`
	ModelName            string `json:"model_name"`
	FullName             string `json:"full_name"`
	DBTable              string `json:"db_table"`
	VerboseName          string `json:"verbose_name"`
	SupportsCustomFields bool   `json:"supports_custom_fields"`
	SupportsTags         bool   `json:"supports_tags"`
	// ExportOnly marks a private mapping table (dcim.portmapping) that can be
	// exported but not loaded or deleted.
	ExportOnly bool `json:"export_only"`
	// WriteDenied marks a protected model (users.*, core.*, extras.* except
	// tags, ...) that can be exported but never loaded or deleted.
	WriteDenied bool `json:"write_denied"`

	// Raw is the undecoded entry.
	Raw json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a model entry and retains the raw document.
func (m *Model) UnmarshalJSON(data []byte) error {
	type alias Model
	var decoded alias
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*m = Model(decoded)
	m.Raw = append(m.Raw[:0], data...)
	return nil
}

// Writable reports whether the model accepts bulk loads and deletes.
func (m Model) Writable() bool { return !m.ExportOnly && !m.WriteDenied }

// Schema is the detailed model description returned by [Client.ModelSchema].
type Schema struct {
	AppLabel             string     `json:"app_label"`
	ModelName            string     `json:"model_name"`
	DBTable              string     `json:"db_table"`
	VerboseName          string     `json:"verbose_name"`
	Fields               []Field    `json:"fields"`
	PrimaryKeyField      string     `json:"primary_key_field"`
	UniqueConstraints    [][]string `json:"unique_constraints"`
	SupportsCustomFields bool       `json:"supports_custom_fields"`
	SupportsTags         bool       `json:"supports_tags"`
	WriteDenied          bool       `json:"write_denied"`
	// ExportOnlyColumns are columns present in an export but not model fields
	// (currently _tags), so Fields plus these describe an export row exactly.
	ExportOnlyColumns []ExportOnlyColumn `json:"export_only_columns"`
	// JSONLFormatVersion is the version of the JSONL value encoding, bumped
	// when the JSON type or encoding of any column changes.
	JSONLFormatVersion int `json:"jsonl_format_version"`

	// Raw is the undecoded schema document.
	Raw json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a schema and retains the raw document.
func (s *Schema) UnmarshalJSON(data []byte) error {
	type alias Schema
	var decoded alias
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*s = Schema(decoded)
	s.Raw = append(s.Raw[:0], data...)
	return nil
}

// FullName returns the model identifier, e.g. "dcim.device".
func (s *Schema) FullName() string { return s.AppLabel + "." + s.ModelName }

// Field returns the field with the given name, or nil.
func (s *Schema) Field(name string) *Field {
	for i := range s.Fields {
		if s.Fields[i].Name == name || s.Fields[i].ColumnName() == name {
			return &s.Fields[i]
		}
	}
	return nil
}

// Field describes one column of a model.
type Field struct {
	Name string `json:"name"`
	// Type is the Django field class, e.g. "CharField", "ForeignKey".
	Type string `json:"type"`
	// DBType is the PostgreSQL column type.
	DBType string `json:"db_type"`
	// ArrowType is the Apache Arrow type for Parquet files.
	ArrowType string `json:"arrow_type"`
	// JSONLType is the JSON type written for this column in exports and
	// expected in JSONL loads ("string", "integer", "number", "boolean",
	// "object", "array").
	JSONLType string `json:"jsonl_type"`
	// ArrayItemType is the JSON type of each element when JSONLType is "array".
	ArrayItemType string `json:"array_item_type"`
	// Nullable is nil when the server omits the key, which is treated as
	// nullable.
	Nullable *bool `json:"nullable"`
	// JSONLNullable reports whether the column may be null in a JSONL row.
	JSONLNullable *bool `json:"jsonl_nullable"`
	PrimaryKey    bool  `json:"primary_key"`
	Unique        bool  `json:"unique"`
	// ForeignKey is the target model ("dcim.site") for FK columns, nil
	// otherwise.
	ForeignKey *string `json:"foreign_key"`
	// Choices lists the permitted values for a choice field, nil otherwise.
	Choices []string `json:"choices"`
	// ChoiceLabels maps each choice value to its display label.
	ChoiceLabels map[string]string `json:"choice_labels"`
	MaxLength    *int              `json:"max_length"`
	Default      any               `json:"default"`

	// Raw is the undecoded field document.
	Raw json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a field and retains the raw document.
func (f *Field) UnmarshalJSON(data []byte) error {
	type alias Field
	var decoded alias
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*f = Field(decoded)
	f.Raw = append(f.Raw[:0], data...)
	return nil
}

// IsNullable reports whether the column accepts NULL.
func (f Field) IsNullable() bool { return f.Nullable == nil || *f.Nullable }

// IsForeignKey reports whether the column is a foreign key.
func (f Field) IsForeignKey() bool { return f.ForeignKey != nil }

// HasDefault reports whether the server supplied a non-null default.
func (f Field) HasDefault() bool { return f.Default != nil }

// Required reports whether a load must supply the column: not the primary key,
// not nullable, and without a default.
func (f Field) Required() bool { return !f.PrimaryKey && !f.IsNullable() && !f.HasDefault() }

// ColumnName returns the column name to use in a data file: foreign keys take
// the required _id suffix.
func (f Field) ColumnName() string {
	if f.IsForeignKey() && !strings.HasSuffix(f.Name, "_id") {
		return f.Name + "_id"
	}
	return f.Name
}

// ExportOnlyColumn describes a column present in exports but not in the model's
// fields.
type ExportOnlyColumn struct {
	Name          string `json:"name"`
	JSONLType     string `json:"jsonl_type"`
	ArrayItemType string `json:"array_item_type"`
	JSONLNullable bool   `json:"jsonl_nullable"`
	Description   string `json:"description"`
}

// Models lists the models TurboBulk can operate on.
func (c *Client) Models(ctx context.Context) ([]Model, error) {
	var models []Model
	if err := c.getJSON(ctx, c.apiBase+"/models/", &models); err != nil {
		return nil, err
	}
	return models, nil
}

// ModelSchema returns the detailed schema for a model, e.g. "dcim.device".
func (c *Client) ModelSchema(ctx context.Context, model string) (*Schema, error) {
	if model == "" {
		return nil, errorf("model is required")
	}
	var schema Schema
	if err := c.getJSON(ctx, c.apiBase+"/models/"+url.PathEscape(model)+"/", &schema); err != nil {
		// The detail endpoint answers 404 with a bare {"error": "Model not
		// found: ..."} and no error_type; classify it so callers can match on
		// ErrorTypeModelNotFound regardless of endpoint.
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound && apiErr.ErrorType == "" {
			apiErr.ErrorType = ErrorTypeModelNotFound
		}
		return nil, err
	}
	return &schema, nil
}

// TemplateField is one entry of a [Template].
type TemplateField struct {
	Name  string
	Value any
	Field Field
}

// Template is an ordered set of column names and example values describing
// what a data file for a model must contain. Foreign keys appear with the
// required _id suffix.
//
// Template marshals to a JSON object in schema order, so it can be written
// straight to a file as a starting point for hand-authored data:
//
//	tmpl, err := client.Template(ctx, "dcim.site", false)
//	out, err := json.MarshalIndent(tmpl, "", "  ")
type Template struct {
	fields []TemplateField
}

// Fields returns the template entries in schema order.
func (t Template) Fields() []TemplateField { return t.fields }

// Len returns the number of fields in the template.
func (t Template) Len() int { return len(t.fields) }

// Names returns the column names in schema order.
func (t Template) Names() []string {
	names := make([]string, 0, len(t.fields))
	for _, f := range t.fields {
		names = append(names, f.Name)
	}
	return names
}

// Has reports whether the template contains a column.
func (t Template) Has(name string) bool {
	_, ok := t.Get(name)
	return ok
}

// Get returns the example value for a column. The value may legitimately be
// nil, so check the boolean rather than the value.
func (t Template) Get(name string) (any, bool) {
	for _, f := range t.fields {
		if f.Name == name {
			return f.Value, true
		}
	}
	return nil, false
}

// Map returns the template as an unordered map.
func (t Template) Map() map[string]any {
	m := make(map[string]any, len(t.fields))
	for _, f := range t.fields {
		m[f.Name] = f.Value
	}
	return m
}

// MarshalJSON encodes the template as a JSON object preserving schema order.
func (t Template) MarshalJSON() ([]byte, error) {
	var buf strings.Builder
	buf.WriteByte('{')
	for i, f := range t.fields {
		if i > 0 {
			buf.WriteByte(',')
		}
		key, err := json.Marshal(f.Name)
		if err != nil {
			return nil, err
		}
		value, err := json.Marshal(f.Value)
		if err != nil {
			return nil, wrapErrorf(err, "encoding template field %q", f.Name)
		}
		buf.Write(key)
		buf.WriteByte(':')
		buf.Write(value)
	}
	buf.WriteByte('}')
	return []byte(buf.String()), nil
}

// Template generates a template describing the columns needed to create rows
// for a model. By default only required columns are included; set
// includeOptional to also emit nullable columns that have defaults.
//
// The primary key is always omitted because the database generates it.
func (c *Client) Template(ctx context.Context, model string, includeOptional bool) (Template, error) {
	schema, err := c.ModelSchema(ctx, model)
	if err != nil {
		return Template{}, err
	}
	return schema.Template(includeOptional), nil
}

// Template builds a [Template] from an already-fetched schema.
func (s *Schema) Template(includeOptional bool) Template {
	tmpl := Template{fields: make([]TemplateField, 0, len(s.Fields))}
	for _, field := range s.Fields {
		if field.PrimaryKey {
			continue
		}
		if field.IsNullable() && field.HasDefault() && !includeOptional {
			continue
		}
		tmpl.fields = append(tmpl.fields, TemplateField{
			Name:  field.ColumnName(),
			Value: exampleValue(field),
			Field: field,
		})
	}
	return tmpl
}

// exampleValue picks a placeholder for a field, matching the Python client's
// type-name matching (and its ordering, which decides ambiguous cases).
func exampleValue(field Field) any {
	if field.Default != nil {
		return field.Default
	}
	switch t := field.Type; {
	case strings.Contains(t, "Char"), strings.Contains(t, "Text"):
		return ""
	case strings.Contains(t, "Int"), strings.Contains(t, "BigInt"):
		return 0
	case strings.Contains(t, "Bool"):
		return false
	case strings.Contains(t, "JSON"):
		return map[string]any{}
	case strings.Contains(t, "Decimal"), strings.Contains(t, "Float"):
		return 0.0
	default:
		return nil
	}
}
