// Package exampleutil holds the few lines every example shares: flag parsing,
// client construction and error reporting. It is deliberately tiny so each
// example stays readable on its own.
package exampleutil

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	turbobulk "github.com/netboxlabs/netbox-turbobulk-go"
)

// Flags are the connection flags shared by all examples.
type Flags struct {
	URL    string
	Token  string
	Prefix string
}

// Define registers the shared flags on the default FlagSet. Call flag.Parse
// afterwards.
func Define(defaultPrefix string) *Flags {
	f := &Flags{}
	flag.StringVar(&f.URL, "url", "", "NetBox URL (default: $NETBOX_URL)")
	flag.StringVar(&f.Token, "token", "", "API token (default: $NETBOX_TOKEN)")
	flag.StringVar(&f.Prefix, "prefix", defaultPrefix, "name prefix for objects this example creates")
	return f
}

// Client builds a client from the flags, falling back to NETBOX_URL and
// NETBOX_TOKEN. The User-Agent names the example so server logs can tell
// examples apart from production traffic.
func (f *Flags) Client(name string, opts ...turbobulk.Option) (*turbobulk.Client, error) {
	all := append([]turbobulk.Option{
		turbobulk.WithBaseURL(f.URL),
		turbobulk.WithToken(f.Token),
		turbobulk.WithUserAgent("turbobulk-example-" + name),
	}, opts...)
	return turbobulk.New(all...)
}

// Context returns a context cancelled by Ctrl-C so a long poll can be aborted
// cleanly.
func Context() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// Exit prints err with as much structured detail as the error carries and
// exits non-zero. Examples call it from main.
func Exit(err error) {
	fmt.Fprintf(os.Stderr, "\nerror: %v\n", err)
	var jobErr *turbobulk.JobFailedError
	var validation *turbobulk.ValidationError
	var apiErr *turbobulk.APIError
	var authErr *turbobulk.AuthenticationError
	switch {
	case errors.As(err, &jobErr):
		if issue := jobErr.Issue(); issue != nil {
			fmt.Fprintf(os.Stderr, "  type:       %s\n", issue.ErrorType)
			if issue.Suggestion != "" {
				fmt.Fprintf(os.Stderr, "  suggestion: %s\n", issue.Suggestion)
			}
		}
		fmt.Fprintf(os.Stderr, "  job:        %s\n", jobErr.Job.JobID)
	case errors.As(err, &validation):
		for _, issue := range validation.Errors {
			fmt.Fprintf(os.Stderr, "  - %s\n", issue)
		}
	case errors.As(err, &apiErr):
		fmt.Fprintf(os.Stderr, "  HTTP %d %s (%s)\n", apiErr.StatusCode, apiErr.ErrorType, apiErr.URL)
	case errors.As(err, &authErr):
		if authErr.Hint != "" {
			fmt.Fprintf(os.Stderr, "  hint: %s\n", authErr.Hint)
		}
	}
	os.Exit(1)
}

// Section prints a heading.
func Section(title string) {
	fmt.Printf("\n== %s\n", title)
}
