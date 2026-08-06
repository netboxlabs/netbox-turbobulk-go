package turbobulk

import (
	"context"
	"strings"
)

// Models lists the models TurboBulk can operate on.
func (c *Client) Models(ctx context.Context) ([]ModelInfo, error) {
	var out []ModelInfo
	if err := c.get(ctx, c.apiBase()+"/models/", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// ModelSchema returns the field-level schema for a single model, identified as
// "app_label.model_name" — for example "dcim.device".
func (c *Client) ModelSchema(ctx context.Context, model string) (*ModelSchema, error) {
	var out ModelSchema
	if err := c.get(ctx, c.apiBase()+"/models/"+model+"/", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Template builds a starter row for a model, mapping field names to zero or
// default values. Foreign-key fields carry the _id suffix TurboBulk requires.
// By default only required fields are included; WithOptionalFields adds
// nullable fields that have defaults.
func (c *Client) Template(ctx context.Context, model string, opts ...TemplateOption) (map[string]any, error) {
	r := newRequest()
	for _, o := range opts {
		o.applyTemplate(r)
	}

	schema, err := c.ModelSchema(ctx, model)
	if err != nil {
		return nil, err
	}

	tmpl := make(map[string]any, len(schema.Fields))
	for _, f := range schema.Fields {
		if f.PrimaryKey {
			continue
		}

		name := f.Name
		if f.ForeignKey != "" && !strings.HasSuffix(name, "_id") {
			name += "_id"
		}

		if f.Nullable && f.Default != nil && !r.includeOptional {
			continue
		}

		tmpl[name] = templateValue(f)
	}
	return tmpl, nil
}

// templateValue picks a starter value for a field: its declared default when
// there is one, otherwise a zero value chosen by substring match on the
// Django field type name.
func templateValue(f SchemaField) any {
	if f.Default != nil {
		return f.Default
	}
	switch t := f.Type; {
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
