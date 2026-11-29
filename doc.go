// Package turbobulk is the official Go client for the TurboBulk NetBox plugin,
// which performs high-throughput bulk load, upsert, delete and export
// operations against NetBox.
//
// It speaks the same HTTP API as the Python client
// (https://github.com/netboxlabs/netbox-turbobulk-public) and offers the same
// capabilities: bulk load (insert/upsert) from JSONL or Parquet files, bulk
// delete by key, bulk export with server-side caching and HTTP 304 revalidation,
// dry-run validation, job status polling, model schema discovery, and a few
// helpers for the ordinary NetBox REST API.
//
// TurboBulk ships with NetBox Cloud and NetBox Enterprise. Write operations
// (Load, Delete) additionally require enable_writes: True in the server's
// plugin configuration.
//
// # Getting started
//
// The client reads NETBOX_URL and NETBOX_TOKEN from the environment when they
// are not passed explicitly:
//
//	client, err := turbobulk.New()
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	job, err := client.Load(ctx, turbobulk.LoadRequest{
//		Model:    "dcim.site",
//		DataPath: "sites.jsonl.gz",
//	})
//	if err != nil {
//		log.Fatal(err)
//	}
//	log.Printf("inserted %d sites in %s", job.Data.RowsInserted, job.Duration())
//
// Every operation takes a request struct. Only Model and the data source are
// required; every other field has a sensible zero value that leaves the server
// default in place. Fields whose server default is not Go's zero value are
// tri-state *bool values, set with [Bool].
//
// # Authentication
//
// The auth scheme is detected from the token format: tokens beginning with
// "nbt_" (NetBox 4.5+ v2 tokens) are sent as "Authorization: Bearer <token>",
// anything else as "Authorization: Token <token>".
//
// # Foreign keys
//
// Foreign key columns in data files must use the _id suffix ("site_id", not
// "site"). [Client.Template] generates field names in the correct form.
//
// # Errors
//
// Every error returned by this package matches errors.Is(err, ErrTurboBulk).
// Use errors.As to reach the typed errors: [AuthenticationError],
// [PermissionDeniedError], [APIError], [JobFailedError], [ValidationError] and
// [ConnectionError].
//
// # Concurrency
//
// A [Client] is safe for concurrent use by multiple goroutines.
package turbobulk

// Version is the version of this client library. It is sent in the User-Agent
// header of every request.
const Version = "0.1.0"
