package turbobulk

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestIssueDecodesStringsObjectsAndOddShapes(t *testing.T) {
	var issues []Issue
	data := `["plain warning", {"error_type":"foreign_key","message":"Referenced site does not exist","column":"site_id","value":"999","referenced_table":"dcim_site","suggestion":"Create the site first","row":12}, {"row":"7","rule":"ip_network_broadcast","message":"network address","severity":"error","field":"address"}, 42]`
	if err := json.Unmarshal([]byte(data), &issues); err != nil {
		t.Fatal(err)
	}
	if len(issues) != 4 {
		t.Fatalf("decoded %d issues", len(issues))
	}
	if issues[0].Message != "plain warning" || issues[0].ErrorType != "" {
		t.Errorf("string issue: %+v", issues[0])
	}
	fk := issues[1]
	if fk.ErrorType != ErrorTypeForeignKey || fk.Column != "site_id" || fk.Value != "999" || fk.Row != "12" {
		t.Errorf("fk issue: %+v", fk)
	}
	if n, ok := fk.RowNumber(); !ok || n != 12 {
		t.Errorf("RowNumber = %d %v", n, ok)
	}
	if s := fk.String(); !strings.Contains(s, "row 12:") || !strings.Contains(s, "site_id=999") || !strings.Contains(s, "-- Create the site first") {
		t.Errorf("String() = %q", s)
	}
	pre := issues[2]
	if pre.Rule != "ip_network_broadcast" || pre.Row != "7" || pre.Field != "address" || pre.Severity != "error" {
		t.Errorf("prevalidation issue: %+v", pre)
	}
	if issues[3].Message != "42" || string(issues[3].Raw) != "42" {
		t.Errorf("odd issue: %+v", issues[3])
	}
}

func TestValidationErrorMessage(t *testing.T) {
	verr := &ValidationError{Model: "dcim.site", Errors: []Issue{{Message: "a"}, {Message: "b", ErrorType: "unique"}}}
	msg := verr.Error()
	if !strings.Contains(msg, "dcim.site") || !strings.Contains(msg, "2 error(s)") || !strings.Contains(msg, "unique: b") {
		t.Errorf("message = %q", msg)
	}
	if !errors.Is(verr, ErrValidation) || !errors.Is(verr, ErrTurboBulk) {
		t.Error("sentinels")
	}
	if (&ValidationError{}).Error() != "validation failed" {
		t.Error("empty message")
	}
}

func TestJobFailedErrorMessage(t *testing.T) {
	var job Job
	raw := `{"job_id":"j","status":"errored","error":"BulkOperationError: boom","data":{"model":"dcim.site","success":false,"error":{"error_type":"unique","message":"Duplicate key: (slug)=(a) already exists","constraint":"dcim_site_slug_key","column":"slug","value":"a","suggestion":"Use upsert mode"}}}`
	if err := json.Unmarshal([]byte(raw), &job); err != nil {
		t.Fatal(err)
	}
	ferr := &JobFailedError{Job: &job}
	if ferr.ErrorType() != ErrorTypeUnique || ferr.Issue() == nil || ferr.Issue().Constraint != "dcim_site_slug_key" {
		t.Errorf("structured error not surfaced: %+v", ferr.Issue())
	}
	if msg := ferr.Error(); !strings.Contains(msg, "job failed: unique: Duplicate key") || !strings.Contains(msg, "-- Use upsert mode") {
		t.Errorf("message = %q", msg)
	}
	if !errors.Is(ferr, ErrJobFailed) {
		t.Error("sentinel")
	}

	// Fall back to the top-level error string, then to "unknown error".
	plain := &JobFailedError{Job: &Job{Error: "worker died"}}
	if plain.Error() != "job failed: worker died" {
		t.Errorf("fallback = %q", plain.Error())
	}
	if (&JobFailedError{}).Error() != "job failed: unknown error" {
		t.Error("nil job")
	}
}

func TestErrorTypeWrapping(t *testing.T) {
	inner := errors.New("disk full")
	err := wrapErrorf(inner, "writing export file %s", "/tmp/x")
	if !errors.Is(err, inner) || !strings.Contains(err.Error(), "disk full") || !strings.Contains(err.Error(), "/tmp/x") {
		t.Errorf("wrapped = %v", err)
	}
	if !errors.Is(err, ErrTurboBulk) || errors.Is(err, ErrTimeout) {
		t.Error("sentinels")
	}
	timeoutErr := &Error{Msg: "slow", Err: ErrTimeout}
	if !errors.Is(timeoutErr, ErrTimeout) {
		t.Error("timeout sentinel")
	}
}

func TestParseErrorBody(t *testing.T) {
	fields, msg, typ := parseErrorBody([]byte(`{"error":"bad filter","error_type":"invalid_filter","extra":1}`))
	if msg != "bad filter" || typ != ErrorTypeInvalidFilter || fields["extra"] == nil {
		t.Errorf("got %q %q %v", msg, typ, fields)
	}
	_, msg, _ = parseErrorBody([]byte(`{"non_field_errors":["filters sent both as JSON and dotted keys"]}`))
	if msg != "filters sent both as JSON and dotted keys" {
		t.Errorf("non_field_errors: %q", msg)
	}
	_, msg, _ = parseErrorBody([]byte(`["not an object"]`))
	if msg != `["not an object"]` {
		t.Errorf("array body: %q", msg)
	}
	_, msg, _ = parseErrorBody([]byte("  \n"))
	if msg != "" {
		t.Errorf("empty: %q", msg)
	}
	if got := truncate("héllo wörld", 3); got != "hé…" && got != "h…" {
		t.Errorf("truncate = %q", got)
	}
}

func TestIssueFlattensPreValidationViolations(t *testing.T) {
	var job Job
	err := json.Unmarshal([]byte(`{"job_id":"j","status":"completed","data":{"model":"ipam.ipaddress","valid":false,"rows":3,"dry_run":true,
	 "errors":[{"message":"Pre-validation failed for ipam.ipaddress: 2 error(s) found","error_type":"pre_validation","validation_result":{"valid":false,"rules_run":["ipaddress_network_broadcast"],
	   "violations":[{"row":"1","rule":"ipaddress_network_broadcast","message":"Cannot assign network address 10.0.0.0","severity":"error"},
	                 {"row":3,"rule":"ipaddress_vrf_uniqueness","message":"Duplicate IP address 10.0.0.10 in batch","severity":"error"},
	                 {"row":2,"rule":"x","message":"soft","severity":"warning"}]}},
	            {"error_type":"foreign_key","message":"dangling"}],"warnings":[]}}`), &job)
	if err != nil {
		t.Fatal(err)
	}
	if len(job.Data.Errors) != 2 || len(job.Data.Errors[0].Violations) != 3 {
		t.Fatalf("raw errors = %+v", job.Data.Errors)
	}
	result, ok := job.DryRunResult()
	if !ok || result.Valid {
		t.Fatal("no dry run result")
	}
	if len(result.Errors) != 3 || len(result.Warnings) != 1 {
		t.Fatalf("errors=%d warnings=%d", len(result.Errors), len(result.Warnings))
	}
	first := result.Errors[0]
	if first.Row != "1" || first.Rule != "ipaddress_network_broadcast" || first.ErrorType != ErrorTypePreValidation || !strings.Contains(first.String(), "row 1:") {
		t.Errorf("first = %+v (%s)", first, first)
	}
	if n, ok := result.Errors[1].RowNumber(); !ok || n != 3 {
		t.Errorf("numeric row = %q", result.Errors[1].Row)
	}
	if result.Errors[2].ErrorType != ErrorTypeForeignKey {
		t.Errorf("plain issue not preserved: %+v", result.Errors[2])
	}
	msg := result.Err().Error()
	if !strings.Contains(msg, "Duplicate IP address") || !strings.Contains(msg, "dangling") {
		t.Errorf("ValidationError message lacks violations: %s", msg)
	}
}
