package turbobulk

import (
	"encoding/json"
	"testing"
)

func TestJobResultDecodesKnownAndUnknownFields(t *testing.T) {
	t.Parallel()
	const body = `{
		"job_id": "550e8400-e29b-41d4-a716-446655440000",
		"name": "Bulk Load",
		"status": "completed",
		"created": "2024-01-15T10:00:00Z",
		"started": "2024-01-15T10:00:01Z",
		"completed": "2024-01-15T10:00:15Z",
		"user": "admin",
		"duration_seconds": 14.5,
		"data": {
			"model": "dcim.device",
			"mode": "insert",
			"rows_processed": 10000,
			"rows_inserted": 10000,
			"tags_processed": 5000,
			"post_hooks": {
				"fix_counters": {"success": true, "rows_updated": 50}
			},
			"some_future_field": "kept in Raw"
		},
		"error": null,
		"another_future_field": 42
	}`

	var got JobResult
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if got.JobID != "550e8400-e29b-41d4-a716-446655440000" {
		t.Errorf("JobID = %q", got.JobID)
	}
	if got.Status != "completed" {
		t.Errorf("Status = %q, want completed", got.Status)
	}
	if got.Created == nil || got.Created.Year() != 2024 {
		t.Errorf("Created = %v, want a 2024 timestamp", got.Created)
	}
	if got.DurationSeconds == nil || *got.DurationSeconds != 14.5 {
		t.Errorf("DurationSeconds = %v, want 14.5", got.DurationSeconds)
	}
	if got.Data == nil {
		t.Fatal("Data = nil")
	}
	if got.Data.RowsInserted != 10000 {
		t.Errorf("Data.RowsInserted = %d, want 10000", got.Data.RowsInserted)
	}
	if got.Data.TagsProcessed != 5000 {
		t.Errorf("Data.TagsProcessed = %d, want 5000", got.Data.TagsProcessed)
	}
	hook, ok := got.Data.PostHooks["fix_counters"]
	if !ok {
		t.Fatal("PostHooks missing fix_counters")
	}
	if !hook.Success || hook.RowsUpdated != 50 {
		t.Errorf("PostHooks[fix_counters] = %+v", hook)
	}
	if _, ok := got.Raw["another_future_field"]; !ok {
		t.Error("Raw missing another_future_field")
	}
	if _, ok := got.Data.Raw["some_future_field"]; !ok {
		t.Error("Data.Raw missing some_future_field")
	}
}

func TestJobResultDecodesNullTimestamps(t *testing.T) {
	t.Parallel()
	const body = `{"job_id":"x","status":"pending","started":null,"completed":null,"duration_seconds":null}`

	var got JobResult
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.Started != nil {
		t.Errorf("Started = %v, want nil", got.Started)
	}
	if got.DurationSeconds != nil {
		t.Errorf("DurationSeconds = %v, want nil", got.DurationSeconds)
	}
}

func TestJobDataDecodesDryRunShape(t *testing.T) {
	t.Parallel()
	const body = `{"model":"dcim.device","mode":"insert","dry_run":true,"valid":true,"rows":1000,"errors":[],"warnings":[]}`

	var got JobData
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !got.DryRun || !got.Valid {
		t.Errorf("DryRun=%v Valid=%v, want both true", got.DryRun, got.Valid)
	}
	if got.Rows != 1000 {
		t.Errorf("Rows = %d, want 1000", got.Rows)
	}
	if len(got.Errors) != 0 {
		t.Errorf("Errors = %v, want empty", got.Errors)
	}
}

func TestJobDataDecodesDeleteDryRunShape(t *testing.T) {
	t.Parallel()
	const body = `{"model":"dcim.device","dry_run":true,"valid":true,"rows":500,"fks_would_nullify":25}`

	var got JobData
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.FKsWouldNullify != 25 {
		t.Errorf("FKsWouldNullify = %d, want 25", got.FKsWouldNullify)
	}
}

func TestJobDataDecodesStructuredError(t *testing.T) {
	t.Parallel()
	const body = `{
		"model": "dcim.device",
		"rows_processed": 500,
		"success": false,
		"error": {
			"error_type": "foreign_key",
			"message": "Foreign key violation: site_id=999",
			"column": "site_id",
			"value": "999",
			"referenced_table": "dcim_site",
			"suggestion": "Ensure referenced site exists before inserting"
		}
	}`

	var got JobData
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.Success {
		t.Error("Success = true, want false")
	}
	if got.Error == nil {
		t.Fatal("Error = nil")
	}
	if got.Error.ErrorType != "foreign_key" {
		t.Errorf("Error.ErrorType = %q", got.Error.ErrorType)
	}
	if got.Error.Column != "site_id" {
		t.Errorf("Error.Column = %q", got.Error.Column)
	}
}

func TestModelSchemaDecodesFields(t *testing.T) {
	t.Parallel()
	const body = `{
		"app_label": "dcim",
		"model_name": "site",
		"db_table": "dcim_site",
		"verbose_name": "site",
		"primary_key_field": "id",
		"unique_constraints": [["name", "tenant"]],
		"supports_custom_fields": true,
		"supports_tags": true,
		"fields": [
			{"name":"id","type":"BigAutoField","db_type":"bigint","arrow_type":"int64","primary_key":true,"unique":true,"nullable":false,"foreign_key":null,"max_length":null,"default":null},
			{"name":"site","type":"ForeignKey","db_type":"bigint","arrow_type":"int64","primary_key":false,"unique":false,"nullable":false,"foreign_key":"dcim.site","max_length":null,"default":null},
			{"name":"status","type":"CharField","db_type":"varchar(50)","arrow_type":"string","primary_key":false,"unique":false,"nullable":false,"foreign_key":null,"max_length":50,"default":"active"}
		],
		"some_future_field": 1
	}`

	var got ModelSchema
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if len(got.Fields) != 3 {
		t.Fatalf("len(Fields) = %d, want 3", len(got.Fields))
	}
	if !got.Fields[0].PrimaryKey {
		t.Error("Fields[0].PrimaryKey = false, want true")
	}
	if got.Fields[1].ForeignKey != "dcim.site" {
		t.Errorf("Fields[1].ForeignKey = %q", got.Fields[1].ForeignKey)
	}
	if got.Fields[2].Default != "active" {
		t.Errorf("Fields[2].Default = %v, want active", got.Fields[2].Default)
	}

	// Field names come from the real endpoint, not an invented shape:
	// docs/api-reference.md documents db_table, not table.
	if got.DBTable != "dcim_site" {
		t.Errorf("DBTable = %q, want dcim_site", got.DBTable)
	}
	if got.VerboseName != "site" {
		t.Errorf("VerboseName = %q, want site", got.VerboseName)
	}
	if got.PrimaryKeyField != "id" {
		t.Errorf("PrimaryKeyField = %q, want id", got.PrimaryKeyField)
	}
	if len(got.UniqueConstraints) != 1 || len(got.UniqueConstraints[0]) != 2 {
		t.Errorf("UniqueConstraints = %v, want one two-column constraint", got.UniqueConstraints)
	}
	if !got.SupportsCustomFields || !got.SupportsTags {
		t.Errorf("SupportsCustomFields=%v SupportsTags=%v, want both true",
			got.SupportsCustomFields, got.SupportsTags)
	}
	if got.Fields[0].DBType != "bigint" || got.Fields[0].ArrowType != "int64" {
		t.Errorf("Fields[0] db_type=%q arrow_type=%q", got.Fields[0].DBType, got.Fields[0].ArrowType)
	}
	if !got.Fields[0].Unique {
		t.Error("Fields[0].Unique = false, want true")
	}
	if got.Fields[2].MaxLength == nil || *got.Fields[2].MaxLength != 50 {
		t.Errorf("Fields[2].MaxLength = %v, want 50", got.Fields[2].MaxLength)
	}
	if got.Fields[0].MaxLength != nil {
		t.Errorf("Fields[0].MaxLength = %v, want nil for an explicit JSON null", got.Fields[0].MaxLength)
	}
	if _, ok := got.Raw["some_future_field"]; !ok {
		t.Error("ModelSchema.Raw did not retain the unmodeled field")
	}
	if _, ok := got.Fields[0].Raw["arrow_type"]; !ok {
		t.Error("SchemaField.Raw was not populated")
	}
}

func TestModelInfoDecodesRealListShape(t *testing.T) {
	t.Parallel()
	const body = `{
		"app_label": "dcim",
		"model_name": "device",
		"full_name": "dcim.device",
		"db_table": "dcim_device",
		"verbose_name": "device",
		"supports_custom_fields": true,
		"supports_tags": true,
		"some_future_field": "kept"
	}`

	var got ModelInfo
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.FullName != "dcim.device" {
		t.Errorf("FullName = %q, want dcim.device", got.FullName)
	}
	if got.DBTable != "dcim_device" {
		t.Errorf("DBTable = %q, want dcim_device", got.DBTable)
	}
	if got.VerboseName != "device" {
		t.Errorf("VerboseName = %q, want device", got.VerboseName)
	}
	if !got.SupportsCustomFields || !got.SupportsTags {
		t.Error("SupportsCustomFields/SupportsTags did not decode")
	}
	if _, ok := got.Raw["some_future_field"]; !ok {
		t.Error("ModelInfo.Raw did not retain the unmodeled field")
	}
}

func TestLeafTypesPopulateRaw(t *testing.T) {
	t.Parallel()
	var he JobError
	if err := json.Unmarshal([]byte(`{"error_type":"fk","message":"m","future":1}`), &he); err != nil {
		t.Fatalf("JobError Unmarshal: %v", err)
	}
	if he.ErrorType != "fk" {
		t.Errorf("ErrorType = %q", he.ErrorType)
	}
	if _, ok := he.Raw["future"]; !ok {
		t.Error("JobError.Raw was not populated")
	}

	var ph PostHookResult
	if err := json.Unmarshal([]byte(`{"success":true,"rows_updated":50,"future":2}`), &ph); err != nil {
		t.Fatalf("PostHookResult Unmarshal: %v", err)
	}
	if !ph.Success || ph.RowsUpdated != 50 {
		t.Errorf("PostHookResult = %+v", ph)
	}
	if _, ok := ph.Raw["future"]; !ok {
		t.Error("PostHookResult.Raw was not populated")
	}
}

func TestExportResultDecodesCacheHit(t *testing.T) {
	t.Parallel()
	const body = `{
		"status": "completed",
		"cached": true,
		"cache_key": "abc123def456",
		"cache_created_at": "2025-01-24T10:00:00Z",
		"download_url": "/api/plugins/turbobulk/cache/abc123def456/download/",
		"file_size_bytes": 524288,
		"row_count": 1000,
		"model": "dcim.device"
	}`

	var got ExportResult
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !got.Cached {
		t.Error("Cached = false, want true")
	}
	if got.CacheKey != "abc123def456" {
		t.Errorf("CacheKey = %q", got.CacheKey)
	}
	if got.FileSizeBytes != 524288 {
		t.Errorf("FileSizeBytes = %d", got.FileSizeBytes)
	}
	if got.RowCount != 1000 {
		t.Errorf("RowCount = %d", got.RowCount)
	}
	if got.Status != "completed" {
		t.Errorf("embedded JobResult.Status = %q, want completed", got.Status)
	}
	if _, ok := got.Raw["cache_key"]; !ok {
		t.Error("ExportResult.Raw (via the embedded JobResult) was not populated")
	}
}

func TestExportResultDecodesCacheMiss(t *testing.T) {
	t.Parallel()
	const body = `{"cached":false,"data_changed":true,"message":"Cache invalidated or not found, call again to generate"}`

	var got ExportResult
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.Cached {
		t.Error("Cached = true, want false")
	}
	if !got.DataChanged {
		t.Error("DataChanged = false, want true")
	}
}
