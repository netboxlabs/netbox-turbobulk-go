# Contributing

Thanks for helping improve the TurboBulk Go client.

## Layout

| Module | Purpose |
|---|---|
| `.` | The client. **No third-party dependencies**, Go 1.22+. |
| `parquet/` | Optional Parquet helpers (depends on `parquet-go`). Go 1.24+. |
| `e2e/` | End-to-end suite against a real NetBox + TurboBulk, behind the `e2e` build tag. |
| `examples/` | Runnable examples. |

## Development

```bash
make test        # unit tests, root + parquet
make test-race
make vet lint    # golangci-lint v2 with the repo's .golangci.yml
make fmt         # gofumpt
make deps-check  # fails if the root module gains a dependency
make e2e         # needs a NetBox; see e2e/README.md
```

Install the tools once:

```bash
go install mvdan.cc/gofumpt@latest
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest
```

## Guidelines

- The root module must keep compiling with Go 1.22 and must not import
  anything outside the standard library. Anything that needs a dependency
  belongs in its own nested module (like `parquet/`).
- Public API changes need a CHANGELOG entry and, where behaviour is involved,
  an e2e test. The unit tests use `httptest` servers; the e2e suite is the only
  place real server behaviour is asserted.
- Keep server quirks documented where they are handled (see the comments in
  `http.go`'s error classification and in `e2e/`).
- Commits follow Conventional Commits (`feat:`, `fix:`, `docs:`, ...).

## Releasing

Bump `Version` in `doc.go`, add the CHANGELOG section, tag `vX.Y.Z` on `main`.
The nested modules are tagged as `parquet/vX.Y.Z` when they change.
