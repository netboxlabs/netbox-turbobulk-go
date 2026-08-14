package runner

import (
	"bytes"
	"errors"
	"flag"
	"math"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/netboxlabs/netbox-turbobulk-go"
)

func TestParseReadsFlags(t *testing.T) {
	t.Parallel()
	f := Parse("test", []string{"--url", "http://nb:8080", "--token", "tok", "--prefix", "px", "--count", "7"})

	if f.URL != "http://nb:8080" {
		t.Errorf("URL = %q", f.URL)
	}
	if f.Token != "tok" {
		t.Errorf("Token = %q", f.Token)
	}
	if f.Prefix != "px" {
		t.Errorf("Prefix = %q", f.Prefix)
	}
	if f.Count != 7 {
		t.Errorf("Count = %d", f.Count)
	}
	if f.Cleanup {
		t.Error("Cleanup = true, want false when not passed")
	}
}

func TestParseDefaults(t *testing.T) {
	t.Parallel()
	f := Parse("test", nil)
	if f.Prefix != "test" {
		t.Errorf("Prefix = %q, want the example name as the default", f.Prefix)
	}
	if f.Count != 0 {
		t.Errorf("Count = %d, want 0 when unset", f.Count)
	}
}

func TestParseCleanupFlag(t *testing.T) {
	t.Parallel()
	f := Parse("test", []string{"--cleanup"})
	if !f.Cleanup {
		t.Error("Cleanup = false after --cleanup")
	}
}

func TestSectionFormatting(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	Section(&buf, "STEP 1: EXPORT")

	got := buf.String()
	lines := strings.Split(strings.TrimRight(got, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("Section wrote %d lines, want 3", len(lines))
	}
	if lines[0] != strings.Repeat("=", 60) {
		t.Errorf("rule = %q, want 60 equals signs", lines[0])
	}
	if lines[1] != "STEP 1: EXPORT" {
		t.Errorf("title = %q", lines[1])
	}
	if lines[2] != lines[0] {
		t.Error("closing rule differs from the opening rule")
	}
}

func TestTempPathJoinsSystemTempDir(t *testing.T) {
	t.Parallel()
	got := TempPath("hello_sites.jsonl.gz")
	if !strings.HasSuffix(got, "hello_sites.jsonl.gz") {
		t.Errorf("TempPath = %q, missing the filename", got)
	}
	if got == "hello_sites.jsonl.gz" {
		t.Error("TempPath did not prepend a directory")
	}
}

func TestClientUsesEnvFallbackWhenFlagsEmpty(t *testing.T) {
	t.Setenv("NETBOX_URL", "http://env-nb:8080")
	t.Setenv("NETBOX_TOKEN", "env-tok")

	c, err := Client(Flags{})
	if err != nil {
		t.Fatalf("Client() error = %v", err)
	}
	if c.BaseURL != "http://env-nb:8080" {
		t.Errorf("BaseURL = %q, want the NETBOX_URL fallback", c.BaseURL)
	}
	if c.Token != "env-tok" {
		t.Errorf("Token = %q, want the NETBOX_TOKEN fallback", c.Token)
	}
}

func TestClientFlagsOverrideEnv(t *testing.T) {
	t.Setenv("NETBOX_URL", "http://env-nb:8080")
	t.Setenv("NETBOX_TOKEN", "env-tok")

	c, err := Client(Flags{URL: "http://flag-nb:9090", Token: "flag-tok"})
	if err != nil {
		t.Fatalf("Client() error = %v", err)
	}
	if c.BaseURL != "http://flag-nb:9090" {
		t.Errorf("BaseURL = %q, want the flag value to win over the environment", c.BaseURL)
	}
	if c.Token != "flag-tok" {
		t.Errorf("Token = %q, want the flag value to win over the environment", c.Token)
	}
}

func TestClientErrorsWithoutURLOrEnv(t *testing.T) {
	// Explicitly cleared rather than left alone: a developer's shell may have
	// NETBOX_URL/NETBOX_TOKEN exported for real use against a live instance,
	// and this test must exercise the case where neither is available.
	t.Setenv("NETBOX_URL", "")
	t.Setenv("NETBOX_TOKEN", "")

	if _, err := Client(Flags{}); err == nil {
		t.Error("Client() error = nil, want an error when neither flags nor environment variables are set")
	}
}

// fatalCaseEnv selects, in the re-exec'd child process, which error Fatal is
// called with. Fatal calls os.Exit, so it cannot be called in-process without
// killing the test binary; each TestFatal* test re-runs itself as a
// subprocess with this variable set, and asserts on the child's exit code
// and captured stderr.
const fatalCaseEnv = "RUNNER_TEST_FATAL_CASE"

// runFatalSubprocess re-executes the current test binary, restricted via
// -test.run to testName, with fatalCaseEnv set to caseName. It returns the
// child's exit code and captured stderr.
func runFatalSubprocess(t *testing.T, testName, caseName string) (exitCode int, stderr string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^"+testName+"$")
	cmd.Env = append(os.Environ(), fatalCaseEnv+"="+caseName)
	var buf bytes.Buffer
	cmd.Stderr = &buf
	err := cmd.Run()

	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("subprocess did not exit with an error (got %v); stderr:\n%s", err, buf.String())
	}
	return exitErr.ExitCode(), buf.String()
}

func TestFatalPlainError(t *testing.T) {
	t.Parallel()
	if os.Getenv(fatalCaseEnv) == "plain" {
		Fatal(errors.New("boom"))
		return
	}

	code, stderr := runFatalSubprocess(t, "TestFatalPlainError", "plain")
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr, "boom") {
		t.Errorf("stderr = %q, want it to contain the error message", stderr)
	}
}

func TestFatalJobFailedFullResult(t *testing.T) {
	t.Parallel()
	if os.Getenv(fatalCaseEnv) == "full" {
		Fatal(&turbobulk.JobFailedError{
			Msg: "job failed",
			Result: &turbobulk.JobResult{
				JobID:  "job-123",
				Status: "errored",
				Data: &turbobulk.JobData{
					Error: &turbobulk.JobError{
						Message:    "unique constraint violated",
						Suggestion: "use upsert mode",
					},
				},
			},
		})
		return
	}

	code, stderr := runFatalSubprocess(t, "TestFatalJobFailedFullResult", "full")
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	for _, want := range []string{"job-123", "errored", "unique constraint violated", "use upsert mode"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr = %q, want it to contain %q", stderr, want)
		}
	}
}

func TestFatalJobFailedNilResult(t *testing.T) {
	t.Parallel()
	if os.Getenv(fatalCaseEnv) == "nil-result" {
		// Result is nil: Fatal must not dereference it.
		Fatal(&turbobulk.JobFailedError{Msg: "job failed, no result"})
		return
	}

	code, stderr := runFatalSubprocess(t, "TestFatalJobFailedNilResult", "nil-result")
	if code != 1 {
		t.Errorf("exit code = %d, want 1 (a panic would exit differently)", code)
	}
	if !strings.Contains(stderr, "job failed, no result") {
		t.Errorf("stderr = %q, want it to contain the error message", stderr)
	}
}

func TestFatalJobFailedNilData(t *testing.T) {
	t.Parallel()
	if os.Getenv(fatalCaseEnv) == "nil-data" {
		// Result.Data is nil: Fatal must not dereference it.
		Fatal(&turbobulk.JobFailedError{
			Msg: "job failed",
			Result: &turbobulk.JobResult{
				JobID:  "job-124",
				Status: "failed",
			},
		})
		return
	}

	code, stderr := runFatalSubprocess(t, "TestFatalJobFailedNilData", "nil-data")
	if code != 1 {
		t.Errorf("exit code = %d, want 1 (a panic would exit differently)", code)
	}
	if !strings.Contains(stderr, "job-124") || !strings.Contains(stderr, "failed") {
		t.Errorf("stderr = %q, want it to report the job ID and status", stderr)
	}
	if strings.Contains(stderr, "Details:") {
		t.Errorf("stderr = %q, want no Details line when Data is nil", stderr)
	}
}

func TestIntFieldWholeNumber(t *testing.T) {
	t.Parallel()
	id, ok := IntField(map[string]any{"id": float64(42)}, "id")
	if !ok {
		t.Fatal("ok = false, want true for a whole-number float64")
	}
	if id != 42 {
		t.Errorf("id = %d, want 42", id)
	}
}

func TestIntFieldMissingKey(t *testing.T) {
	t.Parallel()
	_, ok := IntField(map[string]any{"id": float64(42)}, "missing")
	if ok {
		t.Error("ok = true, want false for a missing key")
	}
}

func TestIntFieldStringValue(t *testing.T) {
	t.Parallel()
	_, ok := IntField(map[string]any{"id": "42"}, "id")
	if ok {
		t.Error("ok = true, want false when the value is a string, not a float64")
	}
}

func TestIntFieldNilValue(t *testing.T) {
	t.Parallel()
	_, ok := IntField(map[string]any{"id": nil}, "id")
	if ok {
		t.Error("ok = true, want false when the value is nil")
	}
}

func TestIntFieldNonIntegralFloat(t *testing.T) {
	t.Parallel()
	// 1.5 cannot be an ID. IntField reports it as absent (ok = false) rather
	// than truncating to 1, since silently swapping in a different, valid-
	// looking ID would be worse than the caller noticing the field wasn't
	// the whole number it expected.
	id, ok := IntField(map[string]any{"id": 1.5}, "id")
	if ok {
		t.Errorf("ok = true (id = %d), want false for a non-integral float64", id)
	}
}

func TestFatalJobFailedNilDataError(t *testing.T) {
	t.Parallel()
	if os.Getenv(fatalCaseEnv) == "nil-data-error" {
		// Result.Data.Error is nil: Fatal must not dereference it.
		Fatal(&turbobulk.JobFailedError{
			Msg: "job failed",
			Result: &turbobulk.JobResult{
				JobID:  "job-125",
				Status: "failed",
				Data:   &turbobulk.JobData{},
			},
		})
		return
	}

	code, stderr := runFatalSubprocess(t, "TestFatalJobFailedNilDataError", "nil-data-error")
	if code != 1 {
		t.Errorf("exit code = %d, want 1 (a panic would exit differently)", code)
	}
	if !strings.Contains(stderr, "job-125") || !strings.Contains(stderr, "failed") {
		t.Errorf("stderr = %q, want it to report the job ID and status", stderr)
	}
	if strings.Contains(stderr, "Details:") {
		t.Errorf("stderr = %q, want no Details line when Data.Error is nil", stderr)
	}
}

func TestComma(t *testing.T) {
	cases := []struct {
		n    int64
		want string
	}{
		{0, "0"},
		{7, "7"},
		{999, "999"},
		{1000, "1,000"},
		{34816, "34,816"},
		{1234567, "1,234,567"},
		{-1234, "-1,234"},
		{-999, "-999"},
		{math.MinInt64, "-9,223,372,036,854,775,808"},
	}
	for _, c := range cases {
		if got := Comma(c.n); got != c.want {
			t.Errorf("Comma(%d) = %q, want %q", c.n, got, c.want)
		}
	}
	if got := Comma(34816); got != "34,816" {
		t.Errorf("Comma(int 34816) = %q", got)
	}
}

func TestDuration(t *testing.T) {
	if got := Duration(&turbobulk.JobResult{}); got != "N/A" {
		t.Errorf("Duration(no duration) = %q, want N/A", got)
	}
	d := 1.25
	if got := Duration(&turbobulk.JobResult{DurationSeconds: &d}); got != "1.25" {
		t.Errorf("Duration(1.25) = %q", got)
	}
}

func TestOptionsOmitsEmptyValues(t *testing.T) {
	if got := len(Options("", "")); got != 0 {
		t.Errorf("len(Options(\"\", \"\")) = %d, want 0 so New falls back to the environment", got)
	}
	if got := len(Options("http://nb:8080", "tok")); got != 2 {
		t.Errorf("len(Options(url, token)) = %d, want 2", got)
	}
}

func TestBindSharesFlagSetWithExtraFlags(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	f := Bind(fs)
	extra := fs.Int("extra", 1, "")
	if err := fs.Parse([]string{"--url", "http://nb:8080", "--token", "tok", "--extra", "5"}); err != nil {
		t.Fatal(err)
	}
	if f.URL != "http://nb:8080" || f.Token != "tok" {
		t.Errorf("Bind flags = %+v", *f)
	}
	if *extra != 5 {
		t.Errorf("extra = %d, want the caller's own flag parsed alongside Bind's", *extra)
	}
}

func TestDataAndCountWithoutPayload(t *testing.T) {
	r := &turbobulk.JobResult{}
	if got := Data(r).RowsAffected; got != 0 {
		t.Errorf("Data(no payload).RowsAffected = %d, want 0", got)
	}
	if got := Count(r, Data(r).RowsAffected); got != "N/A" {
		t.Errorf("Count(no payload) = %q, want N/A", got)
	}
}

func TestDataAndCountWithPayload(t *testing.T) {
	r := &turbobulk.JobResult{Data: &turbobulk.JobData{RowsAffected: 0, RowsInserted: 12}}
	if got := Data(r).RowsInserted; got != 12 {
		t.Errorf("Data(r).RowsInserted = %d, want 12", got)
	}
	if got := Count(r, Data(r).RowsAffected); got != "0" {
		t.Errorf("Count(reported 0) = %q, want \"0\", not N/A", got)
	}
}
