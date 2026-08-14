package turbobulk

import (
	"context"
	"fmt"
	"net/url"
	"strings"
)

// RESTGet issues a GET against the NetBox REST API and returns the decoded
// JSON object. The endpoint is relative to the base URL, with or without a
// leading slash — for example "/api/dcim/sites/".
//
// endpoint is used as given. It is a path rather than a single path segment, so
// it is not escaped: doing so would turn its separators into %2F and address
// nothing. Build it from literals, and pass any caller-supplied value through
// params, which url.Values.Encode escapes. Methods that take an identifier
// instead of a path — JobStatus, ModelSchema — escape it for you.
func (c *Client) RESTGet(ctx context.Context, endpoint string, params url.Values) (map[string]any, error) {
	if !strings.HasPrefix(endpoint, "/") {
		endpoint = "/" + endpoint
	}
	var out map[string]any
	if err := c.get(ctx, c.BaseURL+endpoint, params, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// RESTGetAll retrieves every page of a paginated NetBox REST endpoint and
// returns the concatenated results. It follows the "next" URL the API
// returns, extracting its offset query parameter for the following request.
//
// Pages default to 1000 rows (NetBox's maximum page size). A "limit" in params
// sets the page size instead; it never caps the result set, since every page
// is fetched. params is copied before limit/offset are set, so the caller's
// url.Values is not modified and is safe to reuse across calls.
//
// RESTGetAll either returns every row or returns an error, never a partial
// result with a nil error. It fails with a *ValidationError if a page has no
// "results" array, if a result is not a JSON object, or if pagination cannot
// continue: the "next" URL does not parse, carries no offset (for example, a
// gateway rewrote it into an opaque link), or repeats an offset already
// requested (a misbehaving server that holds at one offset or cycles among a
// few).
func (c *Client) RESTGetAll(ctx context.Context, endpoint string, params url.Values) ([]map[string]any, error) {
	q := url.Values{}
	for k, vs := range params {
		for _, v := range vs {
			q.Add(k, v)
		}
	}
	if q.Get("limit") == "" {
		q.Set("limit", "1000")
	}

	var all []map[string]any
	// seenOffsets records every offset already requested. If a response's
	// "next" URL carries an offset we've already used, the server is cycling
	// (constant or otherwise repeating) rather than advancing, and we fail
	// instead of looping forever re-requesting pages we've already seen.
	// Memory is trivial: one short string per page, and a real paginated
	// result set is bounded by its row count anyway.
	seenOffsets := map[string]bool{q.Get("offset"): true}
	for {
		offset := q.Get("offset")
		page, err := c.RESTGet(ctx, endpoint, q)
		if err != nil {
			return nil, err
		}

		results, ok := page["results"].([]any)
		if !ok {
			return nil, restGetAllError(endpoint, offset, `response has no "results" array`)
		}
		for i, item := range results {
			m, ok := item.(map[string]any)
			if !ok {
				return nil, restGetAllError(endpoint, offset, fmt.Sprintf("result %d is %T, not a JSON object", i, item))
			}
			all = append(all, m)
		}

		next, _ := page["next"].(string)
		if next == "" {
			return all, nil
		}
		parsed, err := url.Parse(next)
		if err != nil {
			return nil, restGetAllError(endpoint, offset, fmt.Sprintf("cannot parse next URL %q: %v", next, err))
		}
		nextOffset := parsed.Query().Get("offset")
		if nextOffset == "" {
			return nil, restGetAllError(endpoint, offset, fmt.Sprintf("next URL %q has no offset parameter", next))
		}
		if seenOffsets[nextOffset] {
			return nil, restGetAllError(endpoint, offset, fmt.Sprintf("next URL repeats offset %s already requested; server pagination is cycling", nextOffset))
		}
		seenOffsets[nextOffset] = true
		q.Set("offset", nextOffset)
	}
}

// restGetAllError reports a page RESTGetAll could not use, naming the
// endpoint and the offset of the page that caused it.
func restGetAllError(endpoint, offset, reason string) error {
	if offset == "" {
		offset = "0"
	}
	return &ValidationError{
		Msg: fmt.Sprintf("turbobulk: RESTGetAll %s (offset %s): %s; result set would be incomplete", endpoint, offset, reason),
	}
}

// ContentTypeID resolves a model's ContentType primary key, which generic
// foreign keys such as CableTermination.termination_type require. NetBox
// returns the id as a JSON number, which decodes as float64, not int; the id
// is converted explicitly rather than asserted as int.
//
// The response must hold exactly one result, and that result's app_label and
// model must match the request; otherwise ContentTypeID fails with a
// *ValidationError. DRF silently ignores query params it does not recognize,
// so if NetBox renames a filter (it already moved this endpoint once, from
// /api/extras/content-types/ in 4.1), the server returns an unfiltered page.
// Trusting its first row would return another model's id, which callers
// then bulk-write into termination_type_id.
func (c *Client) ContentTypeID(ctx context.Context, appLabel, model string) (int, error) {
	page, err := c.RESTGet(ctx, "/api/core/object-types/", url.Values{
		"app_label": {appLabel},
		"model":     {model},
	})
	if err != nil {
		return 0, err
	}

	results, _ := page["results"].([]any)
	if len(results) == 0 {
		return 0, &ValidationError{
			Msg: fmt.Sprintf("turbobulk: ContentType not found: %s.%s", appLabel, model),
		}
	}
	if len(results) != 1 {
		return 0, &ValidationError{
			Msg: fmt.Sprintf("turbobulk: object-types lookup for %s.%s returned %d results, want 1; the server may have ignored the app_label/model filters", appLabel, model, len(results)),
		}
	}
	first, ok := results[0].(map[string]any)
	if !ok {
		return 0, &ValidationError{Msg: "turbobulk: malformed object-types response"}
	}
	gotApp, _ := first["app_label"].(string)
	gotModel, _ := first["model"].(string)
	if gotApp != appLabel || gotModel != model {
		return 0, &ValidationError{
			Msg: fmt.Sprintf("turbobulk: object-types lookup for %s.%s returned %q.%q; the server may have ignored the app_label/model filters", appLabel, model, gotApp, gotModel),
		}
	}
	id, ok := first["id"].(float64)
	if !ok {
		return 0, &ValidationError{Msg: "turbobulk: object-types response has no numeric id"}
	}
	return int(id), nil
}
