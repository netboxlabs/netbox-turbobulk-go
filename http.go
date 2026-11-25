package turbobulk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
)

// NewRequest builds an authenticated request. target may be an absolute URL or
// a path relative to the NetBox base URL ("/api/dcim/sites/"). It is the escape
// hatch for endpoints this client does not wrap; pair it with [Client.Do].
func (c *Client) NewRequest(ctx context.Context, method, target string, body io.Reader) (*http.Request, error) {
	resolved, err := c.resolve(target)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, resolved, body)
	if err != nil {
		return nil, wrapErrorf(err, "building %s request for %s", method, target)
	}
	req.Header.Set("Authorization", c.authHeader)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	return req, nil
}

// Do sends a request built by [Client.NewRequest], wrapping transport failures
// in [ConnectionError]. The caller closes the response body and checks the
// status; [Client.CheckResponse] converts error statuses into typed errors.
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, &ConnectionError{Method: req.Method, URL: req.URL.String(), Err: err}
	}
	return resp, nil
}

// CheckResponse converts an error response (status >= 400) into the typed
// error this package would return for it, reading and closing the body. It
// returns nil for any other status and leaves the body untouched.
func (c *Client) CheckResponse(resp *http.Response) error {
	if resp.StatusCode < 400 {
		return nil
	}
	defer func() { _ = resp.Body.Close() }()
	return c.checkResponse(resp.Request, resp, 1)
}

// resolve turns a relative path into an absolute URL on the NetBox host.
func (c *Client) resolve(target string) (string, error) {
	if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") {
		// An absolute URL is accepted only for the configured NetBox origin:
		// every request built here carries the API token, which must not be
		// sent to any other host (or to the same host over plain HTTP).
		if !c.ownHost(target) {
			return "", errorf("refusing to send the API token to %s: not the configured NetBox origin %s", target, c.baseURL)
		}
		return target, nil
	}
	if !strings.HasPrefix(target, "/") {
		target = "/" + target
	}
	return c.baseURL + target, nil
}

// cancelBody ties a per-attempt timeout to the lifetime of a response body, so
// the deadline still covers reading it but is released once the caller is done.
type cancelBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

// Close closes the body and releases the request's timeout.
func (b *cancelBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}

// retryableStatus records a response that was retried, for the final error
// message and for its Retry-After hint.
type retryableStatus struct {
	status     int
	body       string
	after      time.Duration
	afterKnown bool
}

func (e *retryableStatus) Error() string {
	if e.body == "" {
		return fmt.Sprintf("HTTP %d", e.status)
	}
	return fmt.Sprintf("HTTP %d: %s", e.status, e.body)
}

// sendWithRetry issues a request, retrying per the client's [RetryPolicy].
//
// build is called once per attempt so each gets a fresh body: a retry cannot
// replay a consumed reader. That is also why data uploads do not come through
// here; see [RetryPolicy].
//
// The returned response's body is owned by the caller.
func (c *Client) sendWithRetry(
	ctx context.Context,
	timeout time.Duration,
	client *http.Client,
	policy RetryPolicy,
	build func(context.Context) (*http.Request, error),
) (*http.Response, int, error) {
	if client == nil {
		client = c.httpClient
	}

	attempts := policy.attempts()
	var (
		method  string
		target  string
		lastErr error
	)

	for attempt := 1; attempt <= attempts; attempt++ {
		if attempt > 1 {
			delay := jitter(policy.delayBefore(attempt))
			if hinted, ok := lastRetryAfter(lastErr); ok && policy.RespectRetryAfter {
				// A server hint wins over the schedule but never over the cap:
				// "Retry-After: 86400" must not park the caller for a day.
				delay = min(hinted, policy.maxBackoff())
			}
			c.logger.Debug("retrying turbobulk request",
				"method", method, "url", target, "attempt", attempt, "of", attempts,
				"after", delay, "cause", lastErr)
			if err := sleepContext(ctx, delay); err != nil {
				return nil, attempt - 1, &ConnectionError{Method: method, URL: target, Err: err, Attempts: attempt - 1}
			}
		}

		attemptCtx := ctx
		cancel := context.CancelFunc(func() {})
		if timeout > 0 {
			attemptCtx, cancel = context.WithTimeout(ctx, timeout)
		}

		req, err := build(attemptCtx)
		if err != nil {
			cancel()
			return nil, attempt, err
		}
		method, target = req.Method, req.URL.String()

		resp, err := client.Do(req)
		if err != nil {
			attemptExpired := attemptCtx.Err() != nil
			cancel()

			// A canceled or expired caller context is final, never transient.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, attempt, &ConnectionError{Method: method, URL: target, Err: ctxErr, Attempts: attempt}
			}
			// The attempt hit the library's own timeout. Retrying would multiply
			// the caller's bound by MaxAttempts, so report it instead.
			if attemptExpired {
				return nil, attempt, &ConnectionError{
					Method:   method,
					URL:      target,
					Err:      fmt.Errorf("timed out after %s: %w", timeout, context.DeadlineExceeded),
					Attempts: attempt,
				}
			}
			if !policy.RetryTransportErrors || attempt == attempts {
				return nil, attempt, &ConnectionError{Method: method, URL: target, Err: err, Attempts: attempt}
			}
			lastErr = err
			continue
		}

		if attempt < attempts && policy.retriesStatus(resp.StatusCode) {
			hinted, known := retryAfter(resp, time.Now())
			lastErr = &retryableStatus{status: resp.StatusCode, body: drain(resp), after: hinted, afterKnown: known}
			cancel()
			continue
		}

		if timeout > 0 {
			resp.Body = &cancelBody{ReadCloser: resp.Body, cancel: cancel}
		} else {
			cancel()
		}
		// The final attempt's response is returned as-is, even when its status
		// would have been retried: the caller gets a typed error with the real
		// status, and Attempts records that the policy was exhausted.
		return resp, attempt, nil
	}

	return nil, attempts, wrapErrorf(lastErr, "%s %s failed after %d attempts", method, target, attempts)
}

// lastRetryAfter reports a server-supplied Retry-After delay from the previous
// attempt, if there was one.
func lastRetryAfter(err error) (time.Duration, bool) {
	var status *retryableStatus
	if !errors.As(err, &status) || !status.afterKnown {
		return 0, false
	}
	return status.after, true
}

// drain reads a bounded prefix of a response body and closes it, so the
// connection can be reused for the retry.
func drain(resp *http.Response) string {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	_ = resp.Body.Close()
	return strings.TrimSpace(string(body))
}

// sleepContext waits, aborting early if the context ends.
func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// doRequest performs a request and returns the status code and full response
// body. Statuses >= 400 are converted to errors. body is a byte slice rather
// than a reader so that a retry can replay it.
func (c *Client) doRequest(ctx context.Context, method, target, contentType string, body []byte) (int, []byte, error) {
	return c.doRequestWith(ctx, c.retry, method, target, contentType, body)
}

// doRequestWith is doRequest under an explicit retry policy. Writes that are
// not idempotent pass a single-attempt policy.
func (c *Client) doRequestWith(ctx context.Context, policy RetryPolicy, method, target, contentType string, body []byte) (int, []byte, error) {
	resp, attempts, err := c.sendWithRetry(ctx, c.requestTimeout, c.httpClient, policy, func(attemptCtx context.Context) (*http.Request, error) {
		var reader io.Reader = http.NoBody
		if body != nil {
			reader = bytes.NewReader(body)
		}
		req, err := c.NewRequest(attemptCtx, method, target, reader)
		if err != nil {
			return nil, err
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		return req, nil
	})
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if err := c.checkResponse(resp.Request, resp, attempts); err != nil {
		return resp.StatusCode, nil, err
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, &ConnectionError{Method: method, URL: target, Err: err}
	}
	return resp.StatusCode, data, nil
}

func (c *Client) getJSON(ctx context.Context, target string, out any) error {
	_, data, err := c.doRequest(ctx, http.MethodGet, target, "", nil)
	if err != nil {
		return err
	}
	return decodeJSON(data, target, out)
}

func (c *Client) postJSON(ctx context.Context, target string, payload any) (int, []byte, error) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, wrapErrorf(err, "encoding request body for %s", target)
	}
	return c.doRequest(ctx, http.MethodPost, target, "application/json", encoded)
}

func decodeJSON(data []byte, target string, out any) error {
	if out == nil {
		return nil
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return errorf("empty response from %s", target)
	}
	if err := json.Unmarshal(data, out); err != nil {
		return wrapErrorf(err, "decoding response from %s", target)
	}
	return nil
}

// checkResponse converts error responses into typed errors.
//
//   - 401, and a 403 whose detail names the token, become [AuthenticationError]
//     (with a v2 token hint when the configured token is not v2);
//   - the writes-disabled 403 becomes an [APIError] matching [ErrWritesDisabled];
//   - any other 403 becomes [PermissionDeniedError];
//   - everything else becomes [APIError], with error_type and message decoded
//     from a TurboBulk error body when present.
func (c *Client) checkResponse(req *http.Request, resp *http.Response, attempts int) error {
	if resp.StatusCode < 400 {
		return nil
	}

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	body := strings.TrimSpace(string(raw))
	fields, message, errorType := parseErrorBody(raw)

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		lower := strings.ToLower(message)

		if strings.Contains(lower, "write operations are disabled") {
			return &APIError{
				StatusCode: resp.StatusCode,
				Method:     req.Method,
				URL:        req.URL.String(),
				ErrorType:  ErrorTypeWritesDisabled,
				Message:    message,
				Fields:     fields,
				Body:       body,
				Attempts:   attempts,
			}
		}
		if resp.StatusCode == http.StatusForbidden && looksLikePermissionDenial(lower) {
			return &PermissionDeniedError{StatusCode: resp.StatusCode, Detail: message}
		}

		authErr := &AuthenticationError{StatusCode: resp.StatusCode, Detail: message}
		if !isV2Token(c.token) {
			authErr.Hint = v2TokenHint
		}
		return authErr
	}

	return &APIError{
		StatusCode: resp.StatusCode,
		Method:     req.Method,
		URL:        req.URL.String(),
		ErrorType:  errorType,
		Message:    message,
		Fields:     fields,
		Body:       body,
		Attempts:   attempts,
	}
}

// looksLikePermissionDenial distinguishes "you may not do this" from "who are
// you?" in a 403 body. NetBox phrases the former with "permission" (DRF's
// "You do not have permission to perform this action.", TurboBulk's "User lacks
// permission: ...", "This API token is read-only ...").
func looksLikePermissionDenial(lowerDetail string) bool {
	return strings.Contains(lowerDetail, "permission") ||
		strings.Contains(lowerDetail, "read-only") ||
		strings.Contains(lowerDetail, "not allowed")
}

// parseErrorBody decodes a JSON error body, returning the decoded object, the
// best human-readable message, and the error_type when present. Bodies that are
// not JSON objects yield nil fields and the trimmed body as the message.
func parseErrorBody(raw []byte) (fields map[string]json.RawMessage, message, errorType string) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, "", ""
	}
	if err := json.Unmarshal(trimmed, &fields); err != nil || fields == nil {
		// DRF validation errors for list fields can be arrays; otherwise HTML
		// or plain text. Keep whatever we got, bounded.
		return nil, truncate(string(trimmed), 512), ""
	}
	errorType = rawScalarString(fields["error_type"])
	for _, key := range []string{"error", "detail", "message", "non_field_errors"} {
		if value, ok := fields[key]; ok {
			if text := rawToText(value); text != "" {
				return fields, text, errorType
			}
		}
	}
	// A DRF field-validation error: {"model": ["This field is required."]}.
	var parts []string
	for key, value := range fields {
		if key == "error_type" {
			continue
		}
		if text := rawToText(value); text != "" {
			parts = append(parts, key+": "+text)
		}
	}
	if len(parts) > 0 {
		slices.Sort(parts)
		return fields, strings.Join(parts, "; "), errorType
	}
	return fields, truncate(string(trimmed), 512), errorType
}

// rawToText renders a JSON string, number, or array of strings as text.
func rawToText(raw json.RawMessage) string {
	if s := rawScalarString(raw); s != "" && !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) && !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
		return s
	}
	var list []json.RawMessage
	if err := json.Unmarshal(raw, &list); err == nil {
		parts := make([]string, 0, len(list))
		for _, item := range list {
			if text := rawToText(item); text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, "; ")
	}
	return ""
}

// truncate shortens s to at most n bytes on a rune boundary.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && (s[cut]&0xC0) == 0x80 {
		cut--
	}
	return s[:cut] + "…"
}
