# Examples

Each directory is a standalone `main` package. All examples read `NETBOX_URL`
and `NETBOX_TOKEN` from the environment (or `--url` / `--token`) and name the
objects they create after `--prefix`, so they are easy to find and remove.

```bash
export NETBOX_URL="https://netbox.example.com"
export NETBOX_TOKEN="nbt_..."

go run ./verify --test-data           # is TurboBulk installed and usable?
go run ./hello --count 10
go run ./validation                   # writes nothing
go run ./export-transform --prefix hello
go run ./run-all --skip-large         # every example in order, then cleanup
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
| [interface-bulk](interface-bulk/main.go) | Dependency ordering: devices first, then interfaces carrying `device_id`; upsert on the named device constraint |
| [cable-connections](cable-connections/main.go) | Two-phase cabling: `dcim.cable` rows, export to learn ids, then `dcim.cabletermination` rows with `ObjectTypeID`; cable-link and cable-path hooks |
| [gpu-datacenter](gpu-datacenter/main.go) | Iterative design tool for a spine-leaf GPU fabric (`setup`/`devices`/`push`/`status`/`delete`/`teardown`): streamed files, dry run before push, export-driven deletes, scales to 200K cables |
| [event-streams](event-streams/main.go) | Event dispatch on and off per request, reading `EventDispatchJobID`, where the server-wide switch lives |
| [verify](verify/main.go) | Installation check with ✓/✗ output and a non-zero exit on failure; `--test-data` inserts and deletes three sites |
| [run-all](run-all/main.go) | Runs the examples in dependency order with one prefix, stops on the first failure, removes what was created, prints a summary |

The shared generator for the GPU fabric lives in
[`internal/topology`](internal/topology/topology.go): a deterministic plan of
devices, interfaces and cables streamed through callbacks, so the 200,000-cable
design never has to fit in memory.

Everything except `validation` (without `--commit`), `cached-exports` and
`verify` (without `--test-data`) writes to NetBox and needs a token with the
matching `add`/`change`/`delete` permissions and `enable_writes: True` in the
server's plugin configuration.

### Smoke-testing the examples

```bash
cd examples
go run ./run-all --prefix ex$(date +%s)            # includes the small gpu-datacenter sequence
go run ./run-all --skip-large                      # skip gpu-datacenter
go run ./run-all --with-branching                  # also run and merge a branch (needs netbox-branching)
go run ./run-all --keep                            # leave the objects for inspection
```

`run-all` passes `NETBOX_URL`/`NETBOX_TOKEN` to each example, gives each one a
`--prefix` derived from its own, and deletes everything under that prefix
through the REST API at the end (cables, devices, racks, sites, device types,
roles, manufacturers, in that order).

## Python examples

The examples mirror the [Python client's](https://github.com/netboxlabs/netbox-turbobulk-public/tree/main/examples):

| Python | Go |
|---|---|
| `01_hello_turbobulk.py` | `hello` |
| `02_device_inventory.py` | `device-inventory` |
| `03_export_transform.py` | `export-transform` |
| `04_interface_bulk.py` | `interface-bulk` |
| `05_cable_connections.py` | `cable-connections` |
| `06_gpu_datacenter_cabling.py` + `common/topology.py` | `gpu-datacenter` + `internal/topology` |
| `07_post_hooks.py` | `post-hooks` |
| `08_branching_workflow.py` | `branching` |
| `09_cached_exports.py` | `cached-exports` |
| `10_validation_best_practices.py` | `validation` |
| `11_event_streams.py` | `event-streams` |
| `12_format_comparison.py` | `parquet-roundtrip` |
| `verify.py` | `verify` |
| `run_all_examples.py` | `run-all` |

Two things the Go versions do differently, on purpose: `interface-bulk` creates
its own devices instead of requiring existing ones, so it runs standalone; and
`gpu-datacenter` defaults to a one-pod fabric (8 devices, 16 cables) with
`--full` for the Python example's 8-pod topology.

Column names and model conventions are identical: foreign keys are `<field>_id`,
cable terminations reference interfaces through `termination_type_id`
(the ContentType id, see `ObjectTypeID`) and `termination_id`, and device
upserts use the named constraint `dcim_device_unique_name_site_tenant` because
NetBox 4.7 enforces device uniqueness with `NULLS NOT DISTINCT` on the tenant.

## Building

The module uses `replace` directives so it always compiles against the client in
this checkout. To reuse an example in your own code, copy the file into your
module and `go get github.com/netboxlabs/netbox-turbobulk-go`.
