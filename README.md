# Tenant-scoped deployment graph transfer

`Catalog.capture(tenant)` captures one tenant’s service targets and path-to-service references in a consistent SQLite snapshot. `Catalog.install(snapshot)` atomically installs the graph into another database. References must resolve to services in the same tenant. `resolve` shows which real values are available after installation. Retrying the same canonical content is a no-op. An existing tenant with different content is a conflict.

The source and target remain independent, and capture does not retire the source or reconcile subsequent writes. This API installs an immutable configuration graph under one tenant ID. Existing target tenants and their data are kept. The digest identifies canonical install content, with no external attestation.

## Run locally

Python 3.9+ and the standard library. The sample transfers a synthetic deployment graph between two temporary databases and deliberately submits a graph with a missing tenant-local reference.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
target_red=red-backend target_blue=blue-backend private=absent broken_link=rolled_back retry=noop
```
