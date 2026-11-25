package turbobulk

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// restPageSize is the page size used when walking paginated NetBox endpoints.
const restPageSize = 1000

// RESTGet performs a GET against the NetBox REST API and decodes the response
// into out. endpoint is a path such as "/api/dcim/sites/".
//
// This is a convenience for the ordinary NetBox API — resolving foreign keys
// before a bulk load, verifying results after one — not for TurboBulk endpoints.
func (c *Client) RESTGet(ctx context.Context, endpoint string, params url.Values, out any) error {
	return c.getJSON(ctx, withQuery(endpoint, params), out)
}

// listPage is one page of a paginated NetBox list response.
type listPage struct {
	Count   int               `json:"count"`
	Next    *string           `json:"next"`
	Results []json.RawMessage `json:"results"`
}

// RESTGetAll walks a paginated NetBox endpoint and returns every result as raw
// JSON. Use [RESTList] to decode into a concrete type instead.
//
// A "limit" in params sets the page size (default 1000, NetBox's maximum); it
// never caps the result set. RESTGetAll returns every row or an error, never a
// partial result: a next link without an offset, or one that repeats an offset
// already fetched, is an error rather than an infinite loop.
func (c *Client) RESTGetAll(ctx context.Context, endpoint string, params url.Values) ([]json.RawMessage, error) {
	query := url.Values{}
	for key, values := range params {
		query[key] = append([]string(nil), values...)
	}
	if query.Get("limit") == "" {
		query.Set("limit", strconv.Itoa(restPageSize))
	}

	seen := map[string]bool{query.Get("offset"): true}
	var results []json.RawMessage
	for {
		var page listPage
		if err := c.getJSON(ctx, withQuery(endpoint, query), &page); err != nil {
			return nil, err
		}
		results = append(results, page.Results...)

		if page.Next == nil || *page.Next == "" {
			return results, nil
		}
		next, err := url.Parse(*page.Next)
		if err != nil {
			return nil, wrapErrorf(err, "parsing pagination URL %q from %s", *page.Next, endpoint)
		}
		offset := next.Query().Get("offset")
		if offset == "" {
			return nil, errorf("pagination URL %q from %s has no offset; result set would be incomplete", *page.Next, endpoint)
		}
		if seen[offset] {
			return nil, errorf("pagination of %s repeats offset %s; the server is not advancing", endpoint, offset)
		}
		seen[offset] = true
		query.Set("offset", offset)
	}
}

// RESTList walks a paginated NetBox endpoint and decodes every result into T.
//
//	sites, err := turbobulk.RESTList[Site](ctx, client, "/api/dcim/sites/", nil)
func RESTList[T any](ctx context.Context, c *Client, endpoint string, params url.Values) ([]T, error) {
	raw, err := c.RESTGetAll(ctx, endpoint, params)
	if err != nil {
		return nil, err
	}
	results := make([]T, 0, len(raw))
	for _, item := range raw {
		var decoded T
		if err := json.Unmarshal(item, &decoded); err != nil {
			return nil, wrapErrorf(err, "decoding result from %s", endpoint)
		}
		results = append(results, decoded)
	}
	return results, nil
}

// ObjectTypeID returns the object type (content type) ID for a model, e.g.
// ObjectTypeID(ctx, "dcim", "interface"). Generic foreign keys such as cable
// terminations and IP address assignments need these IDs.
//
// The response is verified to be exactly one object type matching the request,
// so a renamed filter on the server cannot return another model's ID.
func (c *Client) ObjectTypeID(ctx context.Context, appLabel, model string) (int, error) {
	params := url.Values{}
	params.Set("app_label", appLabel)
	params.Set("model", model)

	var page struct {
		Results []struct {
			ID       int    `json:"id"`
			AppLabel string `json:"app_label"`
			Model    string `json:"model"`
		} `json:"results"`
	}
	if err := c.RESTGet(ctx, "/api/core/object-types/", params, &page); err != nil {
		return 0, err
	}
	for _, result := range page.Results {
		if result.AppLabel == appLabel && result.Model == model {
			return result.ID, nil
		}
	}
	if len(page.Results) > 0 {
		return 0, errorf("object type lookup for %s.%s returned %d unrelated results; the server ignored the filter", appLabel, model, len(page.Results))
	}
	return 0, errorf("object type not found: %s.%s", appLabel, model)
}

func withQuery(endpoint string, params url.Values) string {
	if len(params) == 0 {
		return endpoint
	}
	sep := "?"
	if strings.Contains(endpoint, "?") {
		sep = "&"
	}
	return endpoint + sep + params.Encode()
}

// RESTPost sends a JSON body to a NetBox REST endpoint and decodes the JSON
// response into out (which may be nil). It is a convenience for creating the
// reference objects a bulk load depends on, such as a manufacturer or a tag,
// using the client's authentication, timeouts and error classification.
// Non-2xx responses are returned as [*APIError] (or the authentication and
// permission error types). Writes are sent exactly once; the retry policy
// does not apply to them.
func (c *Client) RESTPost(ctx context.Context, endpoint string, body, out any) error {
	return c.restWrite(ctx, http.MethodPost, endpoint, body, out)
}

// RESTDelete issues a DELETE to a NetBox REST endpoint. A body, when given, is
// sent as JSON; NetBox list endpoints accept a list of {"id": n} objects for
// bulk deletion.
func (c *Client) RESTDelete(ctx context.Context, endpoint string, body any) error {
	return c.restWrite(ctx, http.MethodDelete, endpoint, body, nil)
}

func (c *Client) restWrite(ctx context.Context, method, endpoint string, body, out any) error {
	if endpoint == "" {
		return errorf("endpoint is required")
	}
	var payload []byte
	contentType := ""
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return wrapErrorf(err, "encoding %s body", method)
		}
		contentType = "application/json"
	}
	status, raw, err := c.doRequestWith(ctx, singleAttempt, method, endpoint, contentType, payload)
	if err != nil {
		return err
	}
	if out == nil || status == http.StatusNoContent || len(raw) == 0 {
		return nil
	}
	return decodeJSON(raw, endpoint, out)
}
