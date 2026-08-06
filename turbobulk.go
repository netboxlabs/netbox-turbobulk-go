// Package turbobulk provides a Go client for the TurboBulk NetBox plugin,
// which performs high-performance bulk data operations against NetBox.
//
// The client requires NetBox Cloud or NetBox Enterprise with TurboBulk enabled.
// Write operations (Load, Delete) additionally require enable_writes: True in
// the server's plugin configuration.
//
// Construct a client with New, which reads NETBOX_URL and NETBOX_TOKEN from the
// environment when WithBaseURL and WithToken are not supplied:
//
//	c, err := turbobulk.New()
//	if err != nil {
//		return err
//	}
//	res, err := c.Load(ctx, "dcim.site", "sites.jsonl.gz")
//	if err != nil {
//		return err
//	}
//	fmt.Println(res.Data.RowsAffected)
package turbobulk

// Version is the released version of this client library.
const Version = "0.1.13"
