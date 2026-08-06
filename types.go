package turbobulk

import (
	"encoding/json"
	"time"
)

// JobResult is the status and outcome of a bulk operation job.
type JobResult struct {
	JobID           string     `json:"job_id"`
	Name            string     `json:"name"`
	Status          string     `json:"status"`
	User            string     `json:"user"`
	Error           string     `json:"error"`
	StatusURL       string     `json:"status_url"`
	Message         string     `json:"message"`
	Created         *time.Time `json:"created"`
	Started         *time.Time `json:"started"`
	Completed       *time.Time `json:"completed"`
	DurationSeconds *float64   `json:"duration_seconds"`
	DryRun          bool       `json:"dry_run"`
	Data            *JobData   `json:"data"`

	// Raw holds every field of the decoded response, including those not
	// modeled above.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a job result, retaining the complete response in Raw.
func (r *JobResult) UnmarshalJSON(b []byte) error {
	type plain JobResult // strips JobResult's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(r)); err != nil {
		return err
	}
	return json.Unmarshal(b, &r.Raw)
}

// JobData is the operation-specific payload of a JobResult. Which fields are
// populated depends on the operation and on whether it was a dry run.
type JobData struct {
	Model              string                    `json:"model"`
	Mode               string                    `json:"mode"`
	RowsProcessed      int                       `json:"rows_processed"`
	RowsInserted       int                       `json:"rows_inserted"`
	RowsUpdated        int                       `json:"rows_updated"`
	RowsDeleted        int                       `json:"rows_deleted"`
	RowsAffected       int                       `json:"rows_affected"`
	TagsProcessed      int                       `json:"tags_processed"`
	DryRun             bool                      `json:"dry_run"`
	Valid              bool                      `json:"valid"`
	Success            bool                      `json:"success"`
	Rows               int                       `json:"rows"`
	FKsWouldNullify    int                       `json:"fks_would_nullify"`
	Errors             []any                     `json:"errors"`
	Warnings           []any                     `json:"warnings"`
	PostHooks          map[string]PostHookResult `json:"post_hooks"`
	EventDispatchJobID string                    `json:"event_dispatch_job_id"`
	FileURL            string                    `json:"file_url"`
	FilePath           string                    `json:"file_path"`
	Error              *JobError                 `json:"error"`

	// Raw holds every field of the decoded data object, including those not
	// modeled above.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes job data, retaining the complete object in Raw.
func (d *JobData) UnmarshalJSON(b []byte) error {
	type plain JobData // strips JobData's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(d)); err != nil {
		return err
	}
	return json.Unmarshal(b, &d.Raw)
}

// JobError is the structured error a failed job reports.
type JobError struct {
	ErrorType       string `json:"error_type"`
	Message         string `json:"message"`
	Column          string `json:"column"`
	Value           string `json:"value"`
	ReferencedTable string `json:"referenced_table"`
	Suggestion      string `json:"suggestion"`

	// Raw holds every field of the decoded object.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a job error, retaining the complete object in Raw.
func (e *JobError) UnmarshalJSON(b []byte) error {
	type plain JobError // strips JobError's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(e)); err != nil {
		return err
	}
	return json.Unmarshal(b, &e.Raw)
}

// PostHookResult is the outcome of a single post-operation hook.
type PostHookResult struct {
	Success     bool `json:"success"`
	RowsUpdated int  `json:"rows_updated"`

	// Raw holds every field of the decoded object.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a post-hook result, retaining the complete object in Raw.
func (h *PostHookResult) UnmarshalJSON(b []byte) error {
	type plain PostHookResult // strips PostHookResult's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(h)); err != nil {
		return err
	}
	return json.Unmarshal(b, &h.Raw)
}

// ExportResult is the outcome of an export. It embeds JobResult because an
// export returns either a job result (cache miss, HTTP 202) or a bare cache
// descriptor (cache hit, HTTP 200) from the same call.
type ExportResult struct {
	JobResult

	Cached         bool       `json:"cached"`
	CacheKey       string     `json:"cache_key"`
	CacheCreatedAt *time.Time `json:"cache_created_at"`
	DownloadURL    string     `json:"download_url"`
	FileSizeBytes  int64      `json:"file_size_bytes"`
	RowCount       int        `json:"row_count"`
	DataChanged    bool       `json:"data_changed"`

	// StatusCode is the HTTP status the export call returned: 200 for a cache
	// hit, 202 for a new job, 304 when the caller's cached copy is current.
	// It is set by the client, not decoded from the body.
	StatusCode int `json:"-"`

	// Path is where the downloaded file was written on the local filesystem.
	// Empty when nothing was downloaded. Set by the client, not decoded.
	Path string `json:"-"`
}

// UnmarshalJSON decodes an export response into both the embedded JobResult
// and the export-specific fields.
//
// An anonymous struct is used for the outer fields rather than a defined type:
// any type whose underlying struct embeds JobResult would inherit JobResult's
// promoted UnmarshalJSON and decode only the embedded part. Anonymous structs
// have no promoted methods.
func (r *ExportResult) UnmarshalJSON(b []byte) error {
	if err := r.JobResult.UnmarshalJSON(b); err != nil {
		return err
	}
	var w struct {
		Cached         bool       `json:"cached"`
		CacheKey       string     `json:"cache_key"`
		CacheCreatedAt *time.Time `json:"cache_created_at"`
		DownloadURL    string     `json:"download_url"`
		FileSizeBytes  int64      `json:"file_size_bytes"`
		RowCount       int        `json:"row_count"`
		DataChanged    bool       `json:"data_changed"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	r.Cached, r.CacheKey, r.CacheCreatedAt = w.Cached, w.CacheKey, w.CacheCreatedAt
	r.DownloadURL, r.FileSizeBytes = w.DownloadURL, w.FileSizeBytes
	r.RowCount, r.DataChanged = w.RowCount, w.DataChanged
	return nil
}

// ModelInfo identifies a model TurboBulk can operate on. Field names follow
// the list endpoint documented in docs/api-reference.md.
type ModelInfo struct {
	AppLabel             string `json:"app_label"`
	ModelName            string `json:"model_name"`
	FullName             string `json:"full_name"`
	DBTable              string `json:"db_table"`
	VerboseName          string `json:"verbose_name"`
	SupportsCustomFields bool   `json:"supports_custom_fields"`
	SupportsTags         bool   `json:"supports_tags"`

	// Raw holds every field of the decoded object, including those not
	// modeled above.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes model info, retaining the complete object in Raw.
func (m *ModelInfo) UnmarshalJSON(b []byte) error {
	type plain ModelInfo // strips ModelInfo's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(m)); err != nil {
		return err
	}
	return json.Unmarshal(b, &m.Raw)
}

// ModelSchema is the field-level schema of a single model.
type ModelSchema struct {
	AppLabel             string        `json:"app_label"`
	ModelName            string        `json:"model_name"`
	DBTable              string        `json:"db_table"`
	VerboseName          string        `json:"verbose_name"`
	Fields               []SchemaField `json:"fields"`
	PrimaryKeyField      string        `json:"primary_key_field"`
	UniqueConstraints    [][]string    `json:"unique_constraints"`
	SupportsCustomFields bool          `json:"supports_custom_fields"`
	SupportsTags         bool          `json:"supports_tags"`

	// Raw holds every field of the decoded object, including those not
	// modeled above.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a model schema, retaining the complete object in Raw.
func (s *ModelSchema) UnmarshalJSON(b []byte) error {
	type plain ModelSchema // strips ModelSchema's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(s)); err != nil {
		return err
	}
	return json.Unmarshal(b, &s.Raw)
}

// SchemaField describes one field of a model.
type SchemaField struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	DBType     string `json:"db_type"`
	ArrowType  string `json:"arrow_type"`
	Nullable   bool   `json:"nullable"`
	PrimaryKey bool   `json:"primary_key"`
	Unique     bool   `json:"unique"`
	ForeignKey string `json:"foreign_key"`
	Choices    any    `json:"choices"`
	MaxLength  *int   `json:"max_length"`
	Default    any    `json:"default"`

	// Raw holds every field of the decoded object, including those not
	// modeled above.
	Raw map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes a schema field, retaining the complete object in Raw.
func (f *SchemaField) UnmarshalJSON(b []byte) error {
	type plain SchemaField // strips SchemaField's UnmarshalJSON so this doesn't recurse
	if err := json.Unmarshal(b, (*plain)(f)); err != nil {
		return err
	}
	return json.Unmarshal(b, &f.Raw)
}
