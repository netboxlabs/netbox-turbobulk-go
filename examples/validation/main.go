// Command validation shows how to find out what a model needs and how to read
// the different kinds of validation feedback TurboBulk gives.
//
//	go run ./validation            # template, dry runs, pre-validation rules
//	go run ./validation --commit   # also perform a real load with full validation
//
// Without --commit nothing is written.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
	"github.com/netboxlabs/netbox-turbobulk-go/examples/internal/exampleutil"
)

func main() {
	flags := exampleutil.Define("validation-demo")
	commit := flag.Bool("commit", false, "perform a real load after the dry runs")
	flag.Parse()

	client, err := flags.Client("validation")
	if err != nil {
		exampleutil.Exit(err)
	}
	ctx, stop := exampleutil.Context()
	defer stop()

	exampleutil.Section("What does dcim.site need?")
	schema, err := client.ModelSchema(ctx, "dcim.site")
	if err != nil {
		exampleutil.Exit(err)
	}
	for _, f := range schema.Fields {
		if f.Required() {
			fmt.Printf("  %-20s %-10s required\n", f.ColumnName(), f.JSONLType)
		}
	}
	// Template renders a starter row with example values; includeOptional adds
	// nullable fields that have defaults.
	tmpl, err := client.Template(ctx, "dcim.site", false)
	if err != nil {
		exampleutil.Exit(err)
	}
	encoded, _ := json.MarshalIndent(tmpl, "  ", "  ")
	fmt.Printf("  template: %s\n", encoded)

	exampleutil.Section("Dry run with a foreign-key problem")
	rows := []map[string]any{
		{"name": flags.Prefix + "-ok", "slug": flags.Prefix + "-ok", "status": "active"},
		{"name": flags.Prefix + "-bad-fk", "slug": flags.Prefix + "-bad-fk", "status": "active", "region_id": 999999999},
	}
	path := writeRows(rows)
	result, err := client.Validate(ctx, turbobulk.LoadRequest{Model: "dcim.site", DataPath: path})
	if err != nil {
		exampleutil.Exit(err)
	}
	report(result)

	exampleutil.Section("Dry run against IPAM pre-validation rules")
	// TurboBulk runs model-specific rules before touching the target table:
	// network/broadcast host addresses and in-batch duplicates are flagged
	// per row, with the rule that fired.
	ips := []map[string]any{
		{"address": "10.255.255.0/24", "status": "active"},
		{"address": "10.255.255.10/24", "status": "active"},
		{"address": "10.255.255.10/24", "status": "active"},
	}
	result, err = client.Validate(ctx, turbobulk.LoadRequest{Model: "ipam.ipaddress", DataPath: writeRows(ips)})
	if err != nil {
		exampleutil.Exit(err)
	}
	report(result)

	if !*commit {
		fmt.Println("\nre-run with --commit to perform a real load")
		return
	}

	exampleutil.Section("Real load with full validation")
	// ValidationFull runs Django's full_clean() on the merged rows and rolls the
	// load back if any row fails. It is slower; use it when data comes from a
	// source you do not control.
	job, err := client.Load(ctx, turbobulk.LoadRequest{
		Model: "dcim.site", DataPath: writeRows(rows[:1]), ValidationMode: turbobulk.ValidationFull,
		Progress: turbobulk.LogProgress(os.Stdout),
	})
	var jobErr *turbobulk.JobFailedError
	switch {
	case errors.As(err, &jobErr):
		fmt.Printf("load rejected: %v\n", err)
	case err != nil:
		exampleutil.Exit(err)
	default:
		fmt.Printf("loaded %d rows; full_validation=%s\n", job.Data.RowsInserted, job.Data.FullValidation)
	}
}

func report(result *turbobulk.DryRunResult) {
	fmt.Printf("  model=%s rows=%d valid=%v\n", result.Model, result.Rows, result.Valid)
	for _, issue := range result.Errors {
		fmt.Printf("  error:   %s\n", issue)
	}
	for _, issue := range result.Warnings {
		fmt.Printf("  warning: %s\n", issue)
	}
	// Err() is nil when the data is valid and a *ValidationError otherwise, so
	// callers can treat an invalid dry run like any other error.
	if err := result.Err(); err != nil {
		fmt.Printf("  -> %T\n", err)
	}
}

func writeRows(rows []map[string]any) string {
	path := filepath.Join(os.TempDir(), "validation-demo.jsonl")
	if err := turbobulk.WriteJSONL(path, rows); err != nil {
		exampleutil.Exit(err)
	}
	return path
}
