package runner

import (
	"bytes"
	"strings"
	"testing"
)

func TestParseReadsFlags(t *testing.T) {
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
	f := Parse("test", nil)
	if f.Prefix != "test" {
		t.Errorf("Prefix = %q, want the example name as the default", f.Prefix)
	}
	if f.Count != 0 {
		t.Errorf("Count = %d, want 0 when unset", f.Count)
	}
}

func TestParseCleanupFlag(t *testing.T) {
	f := Parse("test", []string{"--cleanup"})
	if !f.Cleanup {
		t.Error("Cleanup = false after --cleanup")
	}
}

func TestSectionFormatting(t *testing.T) {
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
	got := TempPath("hello_sites.jsonl.gz")
	if !strings.HasSuffix(got, "hello_sites.jsonl.gz") {
		t.Errorf("TempPath = %q, missing the filename", got)
	}
	if got == "hello_sites.jsonl.gz" {
		t.Error("TempPath did not prepend a directory")
	}
}
