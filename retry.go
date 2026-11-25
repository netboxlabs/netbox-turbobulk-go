package turbobulk

import (
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"time"
)

// Retry defaults. Every one of these can be replaced with [WithRetry].
const (
	// DefaultMaxAttempts is one try plus five retries.
	DefaultMaxAttempts = 6
	// DefaultRetryBackoff is the base delay for exponential backoff.
	DefaultRetryBackoff = time.Second
	// DefaultMaxRetryBackoff caps a single wait between attempts.
	DefaultMaxRetryBackoff = 30 * time.Second
)

// RetryPolicy controls transparent retries of idempotent requests.
//
// Start from [DefaultRetryPolicy] and adjust, or disable retries with
// [WithoutRetry].
//
// # What is not retried, and why
//
// Load and Delete submissions are never retried, whatever this policy says.
// Their request bodies stream the data file, so a second attempt cannot replay
// them; and a retry after a transport error could duplicate rows the server had
// already committed. Retrying a write is a decision only the caller can make
// safely, with knowledge of whether the operation is idempotent — typically by
// using ModeUpsert with conflict fields and calling Load again.
//
// Everything else is retried: reads are idempotent, and a duplicated export
// submission costs the server at most a second job, which its cache usually
// collapses.
//
// A request that hit the client's own per-attempt timeout is not retried
// either: that would silently multiply the timeout by MaxAttempts.
type RetryPolicy struct {
	// MaxAttempts bounds total attempts, including the first. Values below 1
	// are treated as 1 (no retries).
	MaxAttempts int

	// Backoff is the base delay. The first retry is immediate, then Backoff,
	// 2×Backoff, 4×Backoff, and so on.
	Backoff time.Duration

	// MaxBackoff caps any single wait. Zero means [DefaultMaxRetryBackoff].
	MaxBackoff time.Duration

	// Statuses are the response codes worth retrying.
	//
	// 500 is deliberately absent from the default: NetBox returns it for
	// permanent application errors, so retrying only waits through the whole
	// backoff schedule for the same failure.
	Statuses []int

	// RetryTransportErrors retries dial, TLS, and unexpected-EOF failures.
	// Context cancellation is never retried.
	RetryTransportErrors bool

	// RespectRetryAfter honors a Retry-After header in preference to the
	// computed backoff.
	RespectRetryAfter bool
}

// DefaultRetryPolicy returns the policy used when none is configured: six
// attempts, one-second exponential backoff capped at thirty seconds, retrying
// 429, 502, 503 and 504 plus transport errors, and honoring Retry-After.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:          DefaultMaxAttempts,
		Backoff:              DefaultRetryBackoff,
		MaxBackoff:           DefaultMaxRetryBackoff,
		Statuses:             []int{http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout},
		RetryTransportErrors: true,
		RespectRetryAfter:    true,
	}
}

// attempts returns the effective attempt count.
func (p RetryPolicy) attempts() int {
	if p.MaxAttempts < 1 {
		return 1
	}
	return p.MaxAttempts
}

// retriesStatus reports whether a response code should be retried.
func (p RetryPolicy) retriesStatus(status int) bool {
	return slices.Contains(p.Statuses, status)
}

// maxBackoff is the effective cap on a single wait.
func (p RetryPolicy) maxBackoff() time.Duration {
	if p.MaxBackoff <= 0 {
		return DefaultMaxRetryBackoff
	}
	return p.MaxBackoff
}

// singleAttempt is the policy for requests that must never be resent, such
// as uploads and REST writes: a retried write that the server had already
// applied would duplicate it.
var singleAttempt = RetryPolicy{MaxAttempts: 1}

// jitter spreads a delay over [0.75d, 1.25d] so clients that failed together
// do not retry together.
func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return d
	}
	spread := d / 2
	return d - spread/2 + time.Duration(rand.Int64N(int64(spread)+1)) //nolint:gosec // backoff jitter is not security-sensitive
}

// delayBefore returns how long to wait before the given 1-indexed attempt.
// Attempt 2 (the first retry) is immediate.
func (p RetryPolicy) delayBefore(attempt int) time.Duration {
	if attempt <= 2 {
		return 0
	}
	base := p.Backoff
	if base <= 0 {
		base = DefaultRetryBackoff
	}
	maximum := p.MaxBackoff
	if maximum <= 0 {
		maximum = DefaultMaxRetryBackoff
	}
	shift := attempt - 3 // attempt 3 -> base, attempt 4 -> 2×base, ...
	if shift > 30 {
		return maximum
	}
	delay := base * (1 << shift)
	if delay > maximum || delay <= 0 {
		return maximum
	}
	return delay
}

// retryAfter reads a Retry-After header in either form RFC 9110 permits. The
// boolean is false when the header is absent or unparseable.
func retryAfter(resp *http.Response, now time.Time) (time.Duration, bool) {
	if resp == nil {
		return 0, false
	}
	value := resp.Header.Get("Retry-After")
	if value == "" {
		return 0, false
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		if seconds < 0 {
			return 0, false
		}
		return time.Duration(seconds) * time.Second, true
	}
	if when, err := http.ParseTime(value); err == nil {
		if delay := when.Sub(now); delay > 0 {
			return delay, true
		}
		return 0, true
	}
	return 0, false
}
