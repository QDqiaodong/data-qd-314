# Tenant-scoped deployment graph transfer

`Catalog.capture(tenant)` captures one tenant's service targets and path-to-service references in a consistent SQLite snapshot. `Catalog.install(snapshot)` atomically installs the graph into another database. References must resolve to services in the same tenant. `resolve` shows which real values are available after installation. Retrying the same canonical content is a no-op. An existing tenant with different content is a conflict.

The source and target remain independent, and capture does not retire the source or reconcile subsequent writes. This API installs an immutable configuration graph under one tenant ID. Existing target tenants and their data are kept. The digest identifies canonical install content, with no external attestation.

## Live, no-downtime migration

`LiveTransfer(source, target, tenant, *, on_commit=None)` moves a tenant that is still taking writes between two distinct local catalog files. All migration state is stored inside the two SQLite files, so an independently reopened process can always see which side currently owns the tenant and resume an interrupted copy or switch.

The operator process drives the copy:

1. `begin()` registers the migration identity at revision zero. Re-calling it with the same file pair and tenant reattaches; a missing source tenant raises `KeyError`, and a target tenant of the same name from another source raises `Conflict`.
2. `advance(limit)` copies at most `limit` (4–64) units of work per call and returns `{'processed', 'ready_revision'}`. Progress is committed and survives process restarts; a half-copied graph or batch is never reported as ready. Once the source is idle, repeated calls converge with `processed == 0`.
3. `switch()` returns `target` once the target holds a complete, still-current graph, otherwise `waiting`. A target that is behind can never be published. The result is durable across reopeners and repeated calls. Calling `advance` after the switch raises `Conflict`.

The service process only uses the live entry points:

- `apply(expected_revision, *, services=(), routes=())` writes one validated batch of `(name, target)` / `(path, service)` pairs (`None` deletes) to whichever side currently owns the tenant and returns the new integer revision. A stale `expected_revision` raises `Conflict`; invalid input, oversized graphs or dangling references raise `ValueError` and leave the revision untouched. After a lost return value, call `resolve` to learn the current revision before retrying.
- `resolve(path)` returns `(side, revision, target)` from one committed state; `side` is `'source'` before the cutover and `'target'` afterwards, including for instances created before the switch. Missing paths resolve to target `None`.

Writes and a switch may overlap. If a write commits on the source first, the stale target is rejected (`waiting`) and must be re-copied; if the switch fences the source first, the blocked write is redirected and executes on the target revision line. A successful write always lands on exactly one side.

### Resuming after an operator exit

`on_commit(operation, revision)` runs after each persisted step (`operation='advance'`, passing that step's `ready_revision`) and after a completed switch (`operation='switch'`, passing the handoff revision), with no lock held. The operator may exit the process inside it. A new process without a callback simply constructs `LiveTransfer` against the same two files, calls `begin()` to reattach, and continues with `advance()` / `switch()`; every state transition in the protocol is crash-recoverable and reads keep going to the correct side in the meantime. After the cutover, `Catalog.resolve` on the target shows the tenant's real configuration, while the source keeps its handoff-era revision.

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
