package turbobulk

import (
	"encoding/json"
	"time"
)

// JobResult is the status and outcome of a bulk operation job.
type JobResult struct {
	JobID           string
	Name            string
	Status          string
	User            string
	Error           string
	StatusURL       string
	Message         string
	Created         *time.Time
	Started         *time.Time
	Completed       *time.Time
	DurationSeconds *float64
	DryRun          bool
	Data            *JobData

	// Raw holds every field of the decoded response, including those not
	// modeled above.
	Raw map[string]json.RawMessage
}

type jobResultWire struct {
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
}

// UnmarshalJSON decodes a job result, retaining the complete response in Raw.
func (r *JobResult) UnmarshalJSON(b []byte) error {
	if err := json.Unmarshal(b, &r.Raw); err != nil {
		return err
	}
	var w jobResultWire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	r.JobID, r.Name, r.Status, r.User = w.JobID, w.Name, w.Status, w.User
	r.Error, r.StatusURL, r.Message = w.Error, w.StatusURL, w.Message
	r.Created, r.Started, r.Completed = w.Created, w.Started, w.Completed
	r.DurationSeconds, r.DryRun, r.Data = w.DurationSeconds, w.DryRun, w.Data
	return nil
}

// JobData is the operation-specific payload of a JobResult. Which fields are
// populated depends on the operation and on whether it was a dry run.
type JobData struct {
	Model              string
	Mode               string
	RowsProcessed      int
	RowsInserted       int
	RowsUpdated        int
	RowsDeleted        int
	RowsAffected       int
	TagsProcessed      int
	DryRun             bool
	Valid              bool
	Success            bool
	Rows               int
	FKsWouldNullify    int
	Errors             []any
	Warnings           []any
	PostHooks          map[string]PostHookResult
	EventDispatchJobID string
	FileURL            string
	FilePath           string
	Error              *JobError

	// Raw holds every field of the decoded data object, including those not
	// modeled above.
	Raw map[string]json.RawMessage
}

type jobDataWire struct {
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
}

// UnmarshalJSON decodes job data, retaining the complete object in Raw.
func (d *JobData) UnmarshalJSON(b []byte) error {
	if err := json.Unmarshal(b, &d.Raw); err != nil {
		return err
	}
	var w jobDataWire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*d = JobData{
		Model: w.Model, Mode: w.Mode,
		RowsProcessed: w.RowsProcessed, RowsInserted: w.RowsInserted,
		RowsUpdated: w.RowsUpdated, RowsDeleted: w.RowsDeleted,
		RowsAffected: w.RowsAffected, TagsProcessed: w.TagsProcessed,
		DryRun: w.DryRun, Valid: w.Valid, Success: w.Success,
		Rows: w.Rows, FKsWouldNullify: w.FKsWouldNullify,
		Errors: w.Errors, Warnings: w.Warnings, PostHooks: w.PostHooks,
		EventDispatchJobID: w.EventDispatchJobID,
		FileURL:            w.FileURL, FilePath: w.FilePath,
		Error: w.Error, Raw: d.Raw,
	}
	return nil
}

// JobError is the structured error a failed job reports.
type JobError struct {
	ErrorType       string `json:"error_type"`
	Message         string `json:"message"`
	Column          string `json:"column"`
	Value           string `json:"value"`
	ReferencedTable string `json:"referenced_table"`
	Suggestion      string `json:"suggestion"`
}

// PostHookResult is the outcome of a single post-operation hook.
type PostHookResult struct {
	Success     bool `json:"success"`
	RowsUpdated int  `json:"rows_updated"`
}

// ExportResult is the outcome of an export. It embeds JobResult because an
// export returns either a job result (cache miss, HTTP 202) or a bare cache
// descriptor (cache hit, HTTP 200) from the same call.
type ExportResult struct {
	JobResult

	Cached         bool
	StatusCode     int
	CacheKey       string
	CacheCreatedAt *time.Time
	DownloadURL    string
	FileSizeBytes  int64
	RowCount       int
	DataChanged    bool

	// Path is where the downloaded file was written on the local filesystem.
	// Empty when nothing was downloaded.
	Path string
}

type exportResultWire struct {
	Cached         bool       `json:"cached"`
	CacheKey       string     `json:"cache_key"`
	CacheCreatedAt *time.Time `json:"cache_created_at"`
	DownloadURL    string     `json:"download_url"`
	FileSizeBytes  int64      `json:"file_size_bytes"`
	RowCount       int        `json:"row_count"`
	DataChanged    bool       `json:"data_changed"`
}

// UnmarshalJSON decodes an export response into both the embedded JobResult
// and the export-specific fields.
func (r *ExportResult) UnmarshalJSON(b []byte) error {
	if err := r.JobResult.UnmarshalJSON(b); err != nil {
		return err
	}
	var w exportResultWire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	r.Cached, r.CacheKey, r.CacheCreatedAt = w.Cached, w.CacheKey, w.CacheCreatedAt
	r.DownloadURL, r.FileSizeBytes = w.DownloadURL, w.FileSizeBytes
	r.RowCount, r.DataChanged = w.RowCount, w.DataChanged
	return nil
}

// ModelInfo identifies a model TurboBulk can operate on.
type ModelInfo struct {
	AppLabel  string
	ModelName string
	Label     string

	// Raw holds every field of the decoded object.
	Raw map[string]json.RawMessage
}

type modelInfoWire struct {
	AppLabel  string `json:"app_label"`
	ModelName string `json:"model_name"`
	Label     string `json:"label"`
}

// UnmarshalJSON decodes model info, retaining the complete object in Raw.
func (m *ModelInfo) UnmarshalJSON(b []byte) error {
	if err := json.Unmarshal(b, &m.Raw); err != nil {
		return err
	}
	var w modelInfoWire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	m.AppLabel, m.ModelName, m.Label = w.AppLabel, w.ModelName, w.Label
	return nil
}

// ModelSchema is the field-level schema of a single model.
type ModelSchema struct {
	AppLabel  string
	ModelName string
	Table     string
	Fields    []SchemaField

	// Raw holds every field of the decoded object.
	Raw map[string]json.RawMessage
}

type modelSchemaWire struct {
	AppLabel  string        `json:"app_label"`
	ModelName string        `json:"model_name"`
	Table     string        `json:"table"`
	Fields    []SchemaField `json:"fields"`
}

// UnmarshalJSON decodes a model schema, retaining the complete object in Raw.
func (s *ModelSchema) UnmarshalJSON(b []byte) error {
	if err := json.Unmarshal(b, &s.Raw); err != nil {
		return err
	}
	var w modelSchemaWire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	s.AppLabel, s.ModelName, s.Table, s.Fields = w.AppLabel, w.ModelName, w.Table, w.Fields
	return nil
}

// SchemaField describes one field of a model.
type SchemaField struct {
	Name       string
	Type       string
	PrimaryKey bool
	Nullable   bool
	Default    any
	ForeignKey string

	// Raw holds every field of the decoded object.
	Raw map[string]json.RawMessage
}

type schemaFieldWire struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	PrimaryKey bool   `json:"primary_key"`
	Nullable   bool   `json:"nullable"`
	Default    any    `json:"default"`
	ForeignKey string `json:"foreign_key"`
}

// UnmarshalJSON decodes a schema field, retaining the complete object in Raw.
func (f *SchemaField) UnmarshalJSON(b []byte) error {
	if err := json.Unmarshal(b, &f.Raw); err != nil {
		return err
	}
	var w schemaFieldWire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	f.Name, f.Type, f.PrimaryKey = w.Name, w.Type, w.PrimaryKey
	f.Nullable, f.Default, f.ForeignKey = w.Nullable, w.Default, w.ForeignKey
	return nil
}
