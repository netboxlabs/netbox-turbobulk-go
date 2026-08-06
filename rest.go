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
// returns the concatenated results. It requests pages of 1000 (NetBox's
// maximum page size) and follows the "next" URL the API returns, extracting
// its offset query parameter for the following request. params is copied
// before limit/offset are added, so the caller's url.Values is left
// untouched and safe to reuse across calls. Pagination stops, returning what
// has been collected so far, if the "next" URL is missing an offset or
// repeats one already requested — guarding against a misbehaving server that
// never advances, whether by holding at a constant offset or cycling among a
// few.
func (c *Client) RESTGetAll(ctx context.Context, endpoint string, params url.Values) ([]map[string]any, error) {
	q := url.Values{}
	for k, vs := range params {
		for _, v := range vs {
			q.Add(k, v)
		}
	}
	q.Set("limit", "1000")

	var all []map[string]any
	// seenOffsets records every offset already requested. If a response's
	// "next" URL carries an offset we've already used, the server is cycling
	// (constant or otherwise repeating) rather than advancing, and we stop
	// instead of looping forever re-requesting pages we've already seen.
	// Memory is trivial: one short string per page, and a real paginated
	// result set is bounded by its row count anyway.
	seenOffsets := map[string]bool{q.Get("offset"): true}
	for {
		page, err := c.RESTGet(ctx, endpoint, q)
		if err != nil {
			return nil, err
		}

		if results, ok := page["results"].([]any); ok {
			for _, item := range results {
				if m, ok := item.(map[string]any); ok {
					all = append(all, m)
				}
			}
		}

		next, _ := page["next"].(string)
		if next == "" {
			return all, nil
		}
		parsed, err := url.Parse(next)
		if err != nil {
			return all, nil
		}
		offset := parsed.Query().Get("offset")
		if offset == "" || seenOffsets[offset] {
			return all, nil
		}
		seenOffsets[offset] = true
		q.Set("offset", offset)
	}
}

// ContentTypeID resolves a model's ContentType primary key, which generic
// foreign keys such as CableTermination.termination_type require. NetBox
// returns the id as a JSON number, which decodes as float64, not int; the id
// is converted explicitly rather than asserted as int.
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
	first, ok := results[0].(map[string]any)
	if !ok {
		return 0, &ValidationError{Msg: "turbobulk: malformed object-types response"}
	}
	id, ok := first["id"].(float64)
	if !ok {
		return 0, &ValidationError{Msg: "turbobulk: object-types response has no numeric id"}
	}
	return int(id), nil
}
