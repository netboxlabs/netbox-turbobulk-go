# Examples

Each directory is a standalone `main` package. All examples read `NETBOX_URL`
and `NETBOX_TOKEN` from the environment (or `--url` / `--token`) and name the
objects they create after `--prefix`, so they are easy to find and remove.

```bash
export NETBOX_URL="https://netbox.example.com"
export NETBOX_TOKEN="nbt_..."

go run ./hello --count 10
go run ./validation                   # writes nothing
go run ./export-transform --prefix hello
```

| Example | Shows |
|---|---|
| [hello](hello/main.go) | Client setup, gzipped JSONL, a bulk insert, progress output |
| [device-inventory](device-inventory/main.go) | Resolving foreign keys with the REST helpers, streaming a large file, upsert on a natural key, save hooks |
| [export-transform](export-transform/main.go) | Export with filters and fields → edit locally → validate → upsert by id |
| [validation](validation/main.go) | `ModelSchema`/`Template`, dry runs, per-row pre-validation findings, `ValidationError`, full validation |
| [cached-exports](cached-exports/main.go) | Cache hits, conditional (304) exports with key+version, `CheckExportCache`, force refresh |
| [post-hooks](post-hooks/main.go) | Selecting post-hooks, `ApplySaveHooks`, reading hook results, a max-throughput load |
| [branching](branching/main.go) | Branch-scoped load and export with netbox-branching, optional merge |
| [parquet-roundtrip](parquet-roundtrip/main.go) | The optional `parquet` module: Parquet load file and Parquet export |

Everything except `validation` (without `--commit`) and `cached-exports` writes
to NetBox and needs a token with the matching `add`/`change` permissions and
`enable_writes: True` in the server's plugin configuration.

## Python examples

The examples mirror the [Python client's](https://github.com/netboxlabs/netbox-turbobulk-public/tree/main/examples):

| Python | Go |
|---|---|
| `01_hello_turbobulk.py` | `hello` |
| `02_device_inventory.py` | `device-inventory` |
| `03_export_transform.py` | `export-transform` |
| `07_post_hooks.py` | `post-hooks` |
| `08_branching_workflow.py` | `branching` |
| `09_cached_exports.py` | `cached-exports` |
| `10_validation_best_practices.py` | `validation` |
| `12_format_comparison.py` | `parquet-roundtrip` |

The interface, cable and GPU-datacenter examples (`04`–`06`, `11`) demonstrate
server-side modelling rather than client features; the Python versions apply
unchanged, with the same column names.

## Building

The module uses `replace` directives so it always compiles against the client in
this checkout. To reuse an example in your own code, copy the file into your
module and `go get github.com/netboxlabs/netbox-turbobulk-go`.
