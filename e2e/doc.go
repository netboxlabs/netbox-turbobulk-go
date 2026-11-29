// Package e2e holds the end-to-end suite for the TurboBulk Go client. It runs
// against a real NetBox with the TurboBulk plugin installed and writes enabled,
// and is excluded from ordinary builds by the "e2e" build tag:
//
//	TURBOBULK_E2E_CREDS=/path/to/creds.json go test -tags e2e ./e2e/ -count=1 -v
//
// The credentials file is JSON with the keys url, token_v2, token_v2_readonly,
// token_v1 and token_limited (see e2e/README.md for how to mint them). A
// minimal run needs only NETBOX_URL and NETBOX_TOKEN; tests that need the
// extra tokens skip when they are absent.
//
// Every object the suite creates carries a per-run prefix ("tbgo-<id>-...") and
// is removed afterwards through NetBox's own REST API.
package e2e
