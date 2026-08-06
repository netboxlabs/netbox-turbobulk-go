package turbobulk

import (
	"encoding/json"
	"testing"
)

func TestJobResultDecodesKnownAndUnknownFields(t *testing.T) {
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
	const body = `{
		"app_label": "dcim",
		"model_name": "site",
		"table": "dcim_site",
		"fields": [
			{"name":"id","type":"AutoField","primary_key":true,"nullable":false,"default":null},
			{"name":"site","type":"ForeignKey","primary_key":false,"nullable":false,"default":null,"foreign_key":"dcim.site"},
			{"name":"status","type":"CharField","primary_key":false,"nullable":false,"default":"active"}
		]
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
}

func TestExportResultDecodesCacheHit(t *testing.T) {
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
}

func TestExportResultDecodesCacheMiss(t *testing.T) {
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
