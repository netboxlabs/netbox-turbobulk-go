# TurboBulk Go Client Documentation

High-performance bulk data operations for NetBox, from Go.

## Getting started

- **[Quick Start](quickstart.md)** — install the module and run a first load in five minutes
- **[Examples](../examples/)** — runnable programs, from hello-world to branching and Parquet

## Reference

- **[Client Library](client.md)** — configuring the client, every operation, errors, progress, timeouts, helpers
- **[User Guide](user-guide.md)** — when to use TurboBulk, what it bypasses, validation modes, hooks, runbooks
- **[Branching](branching.md)** — netbox-branching integration

## Support

- **[Troubleshooting](troubleshooting.md)** — common errors and how to resolve them
- **[Changelog](../CHANGELOG.md)** — release history
- **[End-to-end suite](../e2e/README.md)** — how the client is verified against a real NetBox
- **[TurboBulk documentation](https://netboxlabs.com/docs/netbox-cloud/turbobulk/)** — the server side: endpoints, configuration, limits

## Quick links

| I want to... | Go to... |
|---|---|
| Understand when to use TurboBulk | [User Guide — When to use](user-guide.md#when-to-use-turbobulk-vs-the-rest-api) |
| Get started quickly | [Quick Start](quickstart.md) |
| See working code | [Examples](../examples/) |
| Configure retries, timeouts, logging | [Client — Configuration](client.md#configuration) |
| Handle errors idiomatically | [Client — Errors](client.md#errors) |
| Learn about the server side (configuration, endpoints, limits) | [TurboBulk documentation](https://netboxlabs.com/docs/netbox-cloud/turbobulk/) |
| Understand post-operation hooks | [User Guide — Post-operation hooks](user-guide.md#post-operation-hooks) |
| Use export caching well | [Client — Exports](client.md#exports-and-the-cache) |
| Use Parquet | [Client — Parquet](client.md#parquet) |
| Work in a branch | [Branching](branching.md) |
| Troubleshoot a failed job | [Troubleshooting](troubleshooting.md) |
| Move code over from the Python client | [README — Coming from the Python client](../README.md#coming-from-the-python-client) |
