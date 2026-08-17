// Package runner holds the flag parsing, client setup, and output formatting
// shared by the TurboBulk examples, so each example's main.go carries only the
// part that illustrates its topic.
package runner

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/netboxlabs/netbox-turbobulk-go"
)

// Flags holds the command-line options common to the examples. Parse fills all
// of them. An example with flags of its own calls Bind on its own FlagSet,
// which fills only URL and Token.
type Flags struct {
	URL     string
	Token   string
	Prefix  string
	Count   int
	Cleanup bool
}

// Parse reads the shared flags from args, defaulting Prefix to name. Pass
// os.Args[1:] as args.
//
// Parse uses flag.ExitOnError: a bad flag or --help prints usage and calls
// os.Exit, matching the argparse behavior of the Python examples this package
// replaces. These are demo programs run from a terminal, not library code
// whose error path needs to be tested or recovered from, so terminating the
// process is the right response to a usage mistake.
func Parse(name string, args []string) Flags {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	f := Bind(fs)
	fs.StringVar(&f.Prefix, "prefix", name, "name prefix for created objects")
	fs.IntVar(&f.Count, "count", 0, "number of objects to create")
	fs.BoolVar(&f.Cleanup, "cleanup", false, "delete objects created by this example and exit")
	// Parse cannot fail: ExitOnError terminates the process on a bad flag.
	_ = fs.Parse(args)
	return *f
}

// Bind registers --url and --token on fs and returns the Flags they fill once
// fs is parsed. An example that needs flags Parse does not carry, or different
// defaults for them, registers those on the same fs and parses it itself.
func Bind(fs *flag.FlagSet) *Flags {
	var f Flags
	fs.StringVar(&f.URL, "url", "", "NetBox URL (or set NETBOX_URL)")
	fs.StringVar(&f.Token, "token", "", "API token (or set NETBOX_TOKEN)")
	return &f
}

// Client builds a TurboBulk client from the flags, falling back to the
// NETBOX_URL and NETBOX_TOKEN environment variables, with progress printed to
// stdout the way the Python examples printed it.
func Client(f Flags) (*turbobulk.Client, error) {
	opts := append(Options(f.URL, f.Token), turbobulk.WithProgress(turbobulk.LogProgress(os.Stdout)))
	return turbobulk.New(opts...)
}

// Options builds the connection options for turbobulk.New, omitting
// WithBaseURL and WithToken when url or token is empty so New falls back to
// NETBOX_URL and NETBOX_TOKEN. Programs that want a client without Client's
// progress logging pass these to turbobulk.New directly.
func Options(url, token string) []turbobulk.ClientOption {
	var opts []turbobulk.ClientOption
	if url != "" {
		opts = append(opts, turbobulk.WithBaseURL(url))
	}
	if token != "" {
		opts = append(opts, turbobulk.WithToken(token))
	}
	return opts
}

// Section writes a titled banner, reproducing the examples' 60-character rules.
func Section(w io.Writer, title string) {
	rule := strings.Repeat("=", 60)
	_, _ = fmt.Fprintf(w, "%s\n%s\n%s\n", rule, title, rule)
}

// Fatal prints err to stderr and exits non-zero. A *turbobulk.JobFailedError
// additionally reports the job result, matching the Python examples.
func Fatal(err error) {
	fmt.Fprintf(os.Stderr, "\nError: %v\n", err)

	var jf *turbobulk.JobFailedError
	if errors.As(err, &jf) && jf.Result != nil {
		fmt.Fprintf(os.Stderr, "Job %s ended as %q\n", jf.Result.JobID, jf.Result.Status)
		if jf.Result.Data != nil && jf.Result.Data.Error != nil {
			fmt.Fprintf(os.Stderr, "Details: %s\n", jf.Result.Data.Error.Message)
			if s := jf.Result.Data.Error.Suggestion; s != "" {
				fmt.Fprintf(os.Stderr, "Suggestion: %s\n", s)
			}
		}
	}
	os.Exit(1)
}

// TempPath returns name inside the system temp directory. The Python examples
// hardcoded /tmp, which is not portable.
func TempPath(name string) string {
	return filepath.Join(os.TempDir(), name)
}
