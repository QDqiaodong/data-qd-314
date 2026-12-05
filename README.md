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

## Shared-backend group admission and safe drain

`BackendPool(catalog, gate)` sits on top of one published `Catalog` file and one caller-supplied backend quota adapter (`gate`). The pool's work-identity, confirmed-lease and drain-fence state lives in `_pool_*` tables of the Catalog SQLite file; quota occupancy is committed independently by the gate, so a fresh process can rebuild `BackendPool(Catalog(path), gate)` against the same pair of files. The gate implements `available() -> {target: free_quota}` (open but full backends keep a zero value), `usage(target)`, `holdings() -> set[(token, slot, target)]`, `take(token, slot, target) -> bool`, `drop(...)` and idempotent `close(target)`; every call is its own committed result and works across processes. A standalone persistent SQLite implementation for local verification is in `backend_gate.py` (`SqliteGate`).

- `admit(tenant, request_id, groups)` takes `groups` as a 1–16 tuple of slots, each a 1–8 tuple of candidate paths (strings of 1–256 chars). All candidates are resolved from one consistent read of that tenant's committed graph; missing paths and targets the gate does not manage are skipped, and several paths in one slot resolving to the same target collapse to one choice. A capacity-expanded augmenting-path matching places the whole group whenever a complete assignment exists; slots may share a target and each such slot consumes one quota. It returns the target tuple in slot order (for the documented fixture `(("/e-alias", "/w"), ("/e",))` with blue holding one `east` of two and `west` capacity one, the result is `("west", "east")`), or `None` when no complete allocation exists and nothing is left occupied. A missing tenant raises `KeyError`; malformed shape/text raises `ValueError`; identity/capacity violations raise `Conflict`.
- `(tenant, request_id)` is the work identity. The first recorded `groups` are pinned: the same identity with different groups raises `Conflict`. An identical retry after a confirmed lease returns the persisted result (also while the backend is draining) without taking again; a concurrent re-entrant call while an attempt is in flight raises `Conflict`. `release(tenant, request_id)` drops every slot occupancy and returns `True` for the call that completes the release; replay, an unknown identity or one that never held a lease returns `False`. A released identity can never be admitted again (`Conflict`), while an identity whose attempt returned `None` may retry with the original parameters. The pool supports at most 512 distinct identities, at most 128 of them leased or in progress; overflow raises `Conflict` without affecting replays or releases.
- `drain(target)` records an irreversible fence in the Catalog and calls `gate.close(target)`, overlapping safely with admissions (it never waits on an executor blocked inside `take`). It returns `'draining'` while actual `gate.usage(target)` is non-zero and `'retired'` once usage is zero and new takes are refused; repeated calls re-observe the state. A target not configured in the Catalog raises `KeyError`. A lease whose confirmation lands after the drain fence is rolled back even if its take committed before the close; already confirmed leases keep their occupancy until `release`.
- `recover()` is run by the on-call after the failed process is stopped and no other process is admitting/releasing/draining. It drops gate holdings carrying the attempt token of every `trying` request that took quota but never became a persistent lease, finishes `releasing` releases and interrupted closes, and leaves `leased` identities and their holdings untouched. It is repeatable; after it, the original work identity can be retried with its original parameters. Drain decisions always use the gate's actual `usage`/`holdings`, not the count of Catalog lease rows.

The three required cross-process narratives (group placement and replay; a take frozen after commit followed by kill/recover and east drain semantics; a west take frozen across `drain` and resumed into a confirmed-rejection rollback) are executable as:

```sh
python3 -B pool_demo.py
python3 -B -m unittest test_backend_pool -v
```

`pool_demo.py` uses a temporary Catalog plus a separate persistent `SqliteGate` file and multiprocessing events as explicit sync points; it prints the actual target tuples, holdings, usage and drain states and asserts every required outcome.

### Resuming after an operator exit

`on_commit(operation, revision)` runs after each persisted step (`operation='advance'`, passing that step's `ready_revision`) and after a completed switch (`operation='switch'`, passing the handoff revision), with no lock held. The operator may exit the process inside it. A new process without a callback simply constructs `LiveTransfer` against the same two files, calls `begin()` to reattach, and continues with `advance()` / `switch()`; every state transition in the protocol is crash-recoverable and reads keep going to the correct side in the meantime. After the cutover, `Catalog.resolve` on the target shows the tenant's real configuration, while the source keeps its handoff-era revision.

## Run locally

Python 3.9+ and the standard library. The sample transfers a synthetic deployment graph between two temporary databases and deliberately submits a graph with a missing tenant-local reference.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B pool_demo.py
```

`python -B -m unittest -v` discovers both `test_tenant_transfer.py` (static,
snapshot and live-migration regressions) and `test_backend_pool.py`
(BackendPool rules plus cross-process drain/recovery scenarios). The static
sample transfers a synthetic deployment graph between two temporary
databases and deliberately submits a graph with a missing tenant-local
reference; `pool_demo.py` prints the shared-backend narrative described
above.

Expected demonstration output

```text
target_red=red-backend target_blue=blue-backend private=absent broken_link=rolled_back retry=noop
```
