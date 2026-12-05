"""Capture and atomically install one tenant's deployment configuration graph.

Besides the static :class:`Snapshot` / :meth:`Catalog.install` workflow, this
module provides :class:`LiveTransfer`, which copies a tenant that is still
serving writes from one SQLite catalog to another, keeps chasing the source
revisions, and only then moves read/write traffic to the target file.

The migration state lives inside the two catalog files themselves, so an
independent process that reopens them can always tell which side currently
owns the tenant and can resume a stalled copy or switch.
"""
import hashlib
import json
import os
import sqlite3
import uuid
from contextlib import closing, contextmanager
from dataclasses import dataclass


class Conflict(ValueError):
    pass


MAX_GRAPH_ITEMS = 128
MIN_BATCH_CHANGES = 1
MAX_BATCH_CHANGES = 8
MAX_TEXT_LEN = 256
MAX_PRE_SWITCH_BATCHES = 512
MIN_ADVANCE_LIMIT = 4
MAX_ADVANCE_LIMIT = 64
_TRANSFER_DIGEST = 'live-transfer'


@dataclass(frozen=True)
class Snapshot:
    tenant: str
    services: tuple
    routes: tuple

    @property
    def digest(self):
        data = json.dumps((self.tenant, self.services, self.routes), separators=(',', ':'), ensure_ascii=True)
        return hashlib.sha256(data.encode('ascii')).hexdigest()


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _is_text(value):
    return isinstance(value, str) and 1 <= len(value) <= MAX_TEXT_LEN


class Catalog:
    def __init__(self, path):
        self.path = path
        with self._db(write=True) as db:
            self._create_schema(db)

    @staticmethod
    def _create_schema(db):
        db.execute('CREATE TABLE IF NOT EXISTS tenants (id TEXT PRIMARY KEY, installed_digest TEXT NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS services (tenant TEXT REFERENCES tenants(id), name TEXT, '
                   'target TEXT NOT NULL, PRIMARY KEY(tenant,name))')
        db.execute('CREATE TABLE IF NOT EXISTS routes (tenant TEXT, path TEXT, service TEXT NOT NULL, '
                   'PRIMARY KEY(tenant,path), FOREIGN KEY(tenant,service) REFERENCES services(tenant,name))')

    @contextmanager
    def _db(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=3)) as db, db:
            db.execute('PRAGMA foreign_keys=ON')
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @contextmanager
    def _connect(self, *, write=False, foreign_keys=True):
        """Connection used by the live-transfer machinery.

        ``write`` takes an immediate write lock; foreign keys can be disabled
        while the target holds a half-copied baseline graph.
        """
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            db.execute('PRAGMA foreign_keys=%s' % ('ON' if foreign_keys else 'OFF'))
            if write:
                db.execute('BEGIN IMMEDIATE')
            else:
                db.execute('BEGIN')
            try:
                yield db
            except Exception:
                db.rollback()
                raise
            else:
                db.commit()

    @staticmethod
    def _ensure_transfer_schema(db):
        # Registry of the single migration a file participates in.
        db.execute('CREATE TABLE IF NOT EXISTS _transfer_registry ('
                   'tenant TEXT PRIMARY KEY, peer_path TEXT NOT NULL, state TEXT NOT NULL, '
                   'ready_revision INTEGER, cursor_kind TEXT, cursor_key TEXT, batch_count INTEGER NOT NULL, '
                   'cursor_seq INTEGER)')
        # Source-side revision journal and per-batch change ledger.
        db.execute('CREATE TABLE IF NOT EXISTS _transfer_revisions (tenant TEXT, revision INTEGER, '
                   'PRIMARY KEY(tenant,revision))')
        db.execute('CREATE TABLE IF NOT EXISTS _transfer_log (tenant TEXT, revision INTEGER, seq INTEGER, '
                   'kind TEXT NOT NULL, key TEXT NOT NULL, value TEXT, PRIMARY KEY(tenant,revision,seq))')

    def capture(self, tenant):
        with self._db() as db:
            if not db.execute('SELECT 1 FROM tenants WHERE id=?', (tenant,)).fetchone():
                raise KeyError(tenant)
            services = tuple(db.execute('SELECT name,target FROM services WHERE tenant=? ORDER BY name', (tenant,)))
            routes = tuple(db.execute('SELECT path,service FROM routes WHERE tenant=? ORDER BY path', (tenant,)))
            return Snapshot(tenant, services, routes)

    def install(self, snapshot):
        tenant = snapshot.tenant
        if not isinstance(tenant, str) or not tenant:
            raise ValueError('expected a nonempty tenant ID')
        for rows in (snapshot.services, snapshot.routes):
            if any(not isinstance(row, tuple) or len(row) != 2 or not all(isinstance(x, str) and x for x in row)
                   for row in rows):
                raise ValueError('expected nonempty text pairs')
        normalized = Snapshot(tenant, tuple(sorted(snapshot.services)), tuple(sorted(snapshot.routes)))
        digest = normalized.digest
        with self._db(write=True) as db:
            previous = db.execute('SELECT installed_digest FROM tenants WHERE id=?', (tenant,)).fetchone()
            if previous:
                if previous[0] == digest:
                    return False
                raise Conflict(f'tenant {tenant} already has a different snapshot')
            db.execute('INSERT INTO tenants VALUES (?,?)', (tenant, digest))
            db.executemany('INSERT INTO services VALUES (?,?,?)', ((tenant, *row) for row in normalized.services))
            db.executemany('INSERT INTO routes VALUES (?,?,?)', ((tenant, *row) for row in normalized.routes))
        return True

    def resolve(self, tenant, path):
        with self._db() as db:
            answer = db.execute('SELECT s.target FROM routes r JOIN services s '
                                'ON r.tenant=s.tenant AND r.service=s.name WHERE r.tenant=? AND r.path=?',
                                (tenant, path)).fetchone()
            return answer[0] if answer else None


def _validate_batch(services, routes, current_services, current_routes):
    """Validate one apply batch against the graph it would leave behind.

    Returns ``(service_changes, route_changes)`` as ordered lists. Raises
    :class:`ValueError` for any malformed input, oversized graph or dangling
    same-tenant reference; the caller's revision is then left untouched.
    """
    if not isinstance(services, (tuple, list)) or not isinstance(routes, (tuple, list)):
        raise ValueError('services and routes must be sequences of pairs')
    service_changes, route_changes = [], []
    seen_service_keys, seen_route_keys = set(), set()
    for entry in services:
        if (not isinstance(entry, tuple) or len(entry) != 2 or not _is_text(entry[0])
                or (entry[1] is not None and not _is_text(entry[1]))):
            raise ValueError('each service change must be a (name, target) text pair, target may be None')
        name, target = entry
        if name in seen_service_keys:
            raise ValueError(f'service {name!r} appears more than once in the same batch')
        seen_service_keys.add(name)
        service_changes.append((name, target))
    for entry in routes:
        if (not isinstance(entry, tuple) or len(entry) != 2 or not _is_text(entry[0])
                or (entry[1] is not None and not _is_text(entry[1]))):
            raise ValueError('each route change must be a (path, service) text pair, service may be None')
        path, service = entry
        if path in seen_route_keys:
            raise ValueError(f'path {path!r} appears more than once in the same batch')
        seen_route_keys.add(path)
        route_changes.append((path, service))
    total = len(service_changes) + len(route_changes)
    if not MIN_BATCH_CHANGES <= total <= MAX_BATCH_CHANGES:
        raise ValueError(f'a batch must contain {MIN_BATCH_CHANGES}..{MAX_BATCH_CHANGES} changes')

    next_services = dict(current_services)
    next_routes = dict(current_routes)
    for name, target in service_changes:
        if target is None:
            next_services.pop(name, None)
        else:
            next_services[name] = target
    for path, service in route_changes:
        if service is None:
            next_routes.pop(path, None)
        else:
            next_routes[path] = service
    if len(next_services) > MAX_GRAPH_ITEMS or len(next_routes) > MAX_GRAPH_ITEMS:
        raise ValueError(f'a tenant holds at most {MAX_GRAPH_ITEMS} services and {MAX_GRAPH_ITEMS} routes')
    for path, service in next_routes.items():
        if service not in next_services:
            raise ValueError(f'route {path!r} references missing service {service!r}')
    return service_changes, route_changes


class LiveTransfer:
    """Incremental, crash-safe migration of one live tenant between catalogs.

    Constructed against two distinct local :class:`Catalog` files. Call
    :meth:`begin` once (re-calling it reattaches to the same migration); the
    service-facing entry points are :meth:`apply` and :meth:`resolve`, the
    operator-facing ones :meth:`advance` and :meth:`switch`.
    """

    def __init__(self, source, target, tenant, *, on_commit=None):
        if not isinstance(source, Catalog) or not isinstance(target, Catalog):
            raise ValueError('source and target must be Catalog instances')
        if os.path.abspath(source.path) == os.path.abspath(target.path):
            raise ValueError('source and target must be distinct catalog files')
        if not isinstance(tenant, str) or not tenant:
            raise ValueError('tenant must be a nonempty string')
        if on_commit is not None and not callable(on_commit):
            raise ValueError('on_commit must be callable')
        self.source = source
        self.target = target
        self.tenant = tenant
        self.on_commit = on_commit
        self._source_key = os.path.abspath(source.path)
        self._target_key = os.path.abspath(target.path)

    # ------------------------------------------------------------------ begin
    def begin(self):
        """Register the migration identity and remember revision zero.

        Reattaches to an existing migration for the same file pair/tenant.
        Raises :class:`KeyError` when the source tenant is missing and
        :class:`Conflict` when a target tenant of the same name belongs to
        another migration.
        """
        tenant = self.tenant
        with self.source._connect(write=True) as sdb, self.target._connect(write=True) as tdb:
            self.source._ensure_transfer_schema(sdb)
            self.target._ensure_transfer_schema(tdb)
            if not sdb.execute('SELECT 1 FROM tenants WHERE id=?', (tenant,)).fetchone():
                raise KeyError(tenant)

            source_row = sdb.execute('SELECT peer_path,state FROM _transfer_registry WHERE tenant=?',
                                     (tenant,)).fetchone()
            if source_row is not None:
                peer_path, state = source_row
                if os.path.abspath(peer_path) != self._target_key:
                    raise Conflict('tenant is already migrating to a different target file')
                if state == 'switched':
                    # Already cut over: reattaching never moves it back.
                    return
            target_row = tdb.execute('SELECT peer_path,state FROM _transfer_registry WHERE tenant=?',
                                     (tenant,)).fetchone()
            if target_row is not None:
                peer_path, state = target_row
                if os.path.abspath(peer_path) != self._source_key:
                    raise Conflict('target tenant belongs to a different migration')
                if state == 'switched':
                    return
            else:
                # A live tenant row may only exist when this migration owns it.
                if tdb.execute('SELECT 1 FROM tenants WHERE id=?', (tenant,)).fetchone():
                    raise Conflict(f'target already holds tenant {tenant!r} from another source')
                tdb.execute('INSERT INTO tenants VALUES (?,?)', (tenant, _TRANSFER_DIGEST))

            if source_row is None:
                sdb.execute('INSERT INTO _transfer_registry VALUES (?,?,?,?,?,?,?,?)',
                            (tenant, self._target_key, 'active', None, None, None, 0, None))
                sdb.execute('INSERT OR IGNORE INTO _transfer_revisions VALUES (?,0)', (tenant,))
            if target_row is None:
                tdb.execute('INSERT INTO _transfer_registry VALUES (?,?,?,?,?,?,?,?)',
                            (tenant, self._source_key, 'active', None, 'services', None, 0, None))

    # ----------------------------------------------------------------- helpers
    def _source_state(self, db):
        try:
            row = db.execute('SELECT state,ready_revision FROM _transfer_registry WHERE tenant=?',
                             (self.tenant,)).fetchone()
        except sqlite3.OperationalError as exc:  # registry table never created -> begin() not called
            if 'no such table' in str(exc):
                row = None
            else:
                raise
        if row is None:
            raise Conflict('call begin() before using this transfer')
        return row

    def _active_side(self):
        """Return the side currently serving traffic, from committed state."""
        with self.source._connect() as sdb:
            state, _ = self._source_state(sdb)
        if state == 'switched':
            # The source's durable fence is the cutover point. If the target
            # still records a half-finished protocol, conclude it now.
            with self.target._connect(write=True) as tdb:
                trow = tdb.execute('SELECT state FROM _transfer_registry WHERE tenant=?',
                                   (self.tenant,)).fetchone()
                if trow is not None and trow[0] == 'switching':
                    tdb.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?',
                                ('switched', self.tenant))
            return 'target'
        # 'active' or a stale 'switching' fence left by a crashed switch:
        # the target has not installed anything yet, so the source still owns it.
        return 'source'

    def _notify(self, operation, revision):
        if self.on_commit is not None:
            # No transaction or write lock is held at this point.
            self.on_commit(operation, revision)

    # ------------------------------------------------------------------- apply
    def apply(self, expected_revision, *, services=(), routes=()):
        """Commit one batch on whichever side currently owns the tenant.

        Returns the new integer revision. Pre-switch batches are also appended
        to the source change log so :meth:`advance` can ferry them over.
        """
        if not _is_int(expected_revision) or expected_revision < 0:
            raise ValueError('expected_revision must be a non-negative integer (booleans are rejected)')
        side = self._active_side()
        if side == 'source':
            return self._apply_source(expected_revision, services, routes)
        return self._apply_target(expected_revision, services, routes)

    def _current_graph(self, db):
        tenant = self.tenant
        services = dict(db.execute('SELECT name,target FROM services WHERE tenant=?', (tenant,)))
        routes = dict(db.execute('SELECT path,service FROM routes WHERE tenant=?', (tenant,)))
        return services, routes

    def _apply_source(self, expected_revision, services, routes):
        tenant = self.tenant
        # Foreign keys stay off: a legal batch may delete a service before the
        # route that referenced it; batch validation proves the final graph
        # satisfies every same-tenant reference.
        redirect = False
        with self.source._connect(write=True, foreign_keys=False) as db:
            state, _ = self._source_state(db)
            if state == 'switched':
                # A concurrent switch completed between the side check and the
                # lock. Leave this (empty) source transaction without writes so
                # the redirected write never holds two database locks at once.
                redirect = True
            elif state not in ('active', 'switching'):
                raise Conflict(f'unexpected transfer state {state!r}')
            if not redirect:
                revision = db.execute('SELECT COALESCE(MAX(revision),0) FROM _transfer_revisions WHERE tenant=?',
                                      (tenant,)).fetchone()[0]
                if revision != expected_revision:
                    raise Conflict(f'revision moved to {revision}; expected {expected_revision}')
                batch_count = db.execute('SELECT batch_count FROM _transfer_registry WHERE tenant=?',
                                         (tenant,)).fetchone()[0]
                if batch_count >= MAX_PRE_SWITCH_BATCHES:
                    raise Conflict(f'at most {MAX_PRE_SWITCH_BATCHES} batches are allowed before the switch')

                current_services, current_routes = self._current_graph(db)
                service_changes, route_changes = _validate_batch(
                    services, routes, current_services, current_routes)

                next_revision = revision + 1
                for name, target in service_changes:
                    if target is None:
                        db.execute('DELETE FROM services WHERE tenant=? AND name=?', (tenant, name))
                    else:
                        db.execute('INSERT INTO services VALUES (?,?,?) ON CONFLICT(tenant,name) '
                                   'DO UPDATE SET target=excluded.target', (tenant, name, target))
                for path, service in route_changes:
                    if service is None:
                        db.execute('DELETE FROM routes WHERE tenant=? AND path=?', (tenant, path))
                    else:
                        db.execute('INSERT INTO routes VALUES (?,?,?) ON CONFLICT(tenant,path) '
                                   'DO UPDATE SET service=excluded.service', (tenant, path, service))
                seq = 0
                for name, target in service_changes:
                    db.execute('INSERT INTO _transfer_log VALUES (?,?,?,?,?,?)',
                               (tenant, next_revision, seq, 'service', name, target))
                    seq += 1
                for path, service in route_changes:
                    db.execute('INSERT INTO _transfer_log VALUES (?,?,?,?,?,?)',
                               (tenant, next_revision, seq, 'route', path, service))
                    seq += 1
                db.execute('INSERT INTO _transfer_revisions VALUES (?,?)', (tenant, next_revision))
                db.execute('UPDATE _transfer_registry SET batch_count=batch_count+1 WHERE tenant=?', (tenant,))
        if redirect:
            # Source lock is already released; retry on the target revision line.
            return self._apply_target(expected_revision, services, routes)
        return next_revision

    def _apply_target(self, expected_revision, services, routes):
        tenant = self.tenant
        with self.target._connect(write=True, foreign_keys=False) as db:
            row = db.execute('SELECT state FROM _transfer_registry WHERE tenant=?', (tenant,)).fetchone()
            if row is None or row[0] != 'switched':
                # The target only accepts writes once the switch is durably committed.
                raise Conflict('tenant has not switched to this target yet')
            revision = db.execute('SELECT COALESCE(MAX(revision),0) FROM _transfer_revisions WHERE tenant=?',
                                  (tenant,)).fetchone()[0]
            if revision != expected_revision:
                raise Conflict(f'revision moved to {revision}; expected {expected_revision}')
            current_services, current_routes = self._current_graph(db)
            service_changes, route_changes = _validate_batch(
                services, routes, current_services, current_routes)
            next_revision = revision + 1
            for name, target in service_changes:
                if target is None:
                    db.execute('DELETE FROM services WHERE tenant=? AND name=?', (tenant, name))
                else:
                    db.execute('INSERT INTO services VALUES (?,?,?) ON CONFLICT(tenant,name) '
                               'DO UPDATE SET target=excluded.target', (tenant, name, target))
            for path, service in route_changes:
                if service is None:
                    db.execute('DELETE FROM routes WHERE tenant=? AND path=?', (tenant, path))
                else:
                    db.execute('INSERT INTO routes VALUES (?,?,?) ON CONFLICT(tenant,path) '
                               'DO UPDATE SET service=excluded.service', (tenant, path, service))
            db.execute('INSERT INTO _transfer_revisions VALUES (?,?)', (tenant, next_revision))
        return next_revision

    # ----------------------------------------------------------------- resolve
    def resolve(self, path):
        """Return ``(side, revision, target)`` from one committed state."""
        if not isinstance(path, str) or not path:
            raise ValueError('path must be a nonempty string')
        tenant = self.tenant
        side = self._active_side()
        catalog = self.source if side == 'source' else self.target
        with catalog._connect() as db:
            self._source_state(db) if side == 'source' else self._require_target_switched(db)
            revision = db.execute('SELECT COALESCE(MAX(revision),0) FROM _transfer_revisions WHERE tenant=?',
                                  (tenant,)).fetchone()[0]
            answer = db.execute('SELECT s.target FROM routes r JOIN services s '
                                'ON r.tenant=s.tenant AND r.service=s.name '
                                'WHERE r.tenant=? AND r.path=?', (tenant, path)).fetchone()
        return side, revision, answer[0] if answer else None

    def _require_target_switched(self, db):
        try:
            row = db.execute('SELECT state FROM _transfer_registry WHERE tenant=?',
                             (self.tenant,)).fetchone()
        except sqlite3.OperationalError as exc:
            if 'no such table' in str(exc):
                row = None
            else:
                raise
        if row is None:
            raise Conflict('call begin() before using this transfer')
        if row[0] != 'switched':
            raise Conflict('target does not own this tenant yet')

    # ----------------------------------------------------------------- advance
    def advance(self, limit):
        """Copy at most ``limit`` units of work toward a complete target graph."""
        if not _is_int(limit) or not MIN_ADVANCE_LIMIT <= limit <= MAX_ADVANCE_LIMIT:
            raise ValueError(f'limit must be an integer in {MIN_ADVANCE_LIMIT}..{MAX_ADVANCE_LIMIT}')
        tenant = self.tenant
        with self.target._connect(write=True, foreign_keys=False) as tdb:
            self.target._ensure_transfer_schema(tdb)
            row = tdb.execute('SELECT state,ready_revision,cursor_kind,cursor_key,batch_count,cursor_seq '
                              'FROM _transfer_registry WHERE tenant=?', (tenant,)).fetchone()
            if row is None:
                raise Conflict('call begin() before advancing this transfer')
            state, ready_revision, cursor_kind, cursor_key, batch_count, cursor_seq = row
            if state == 'switched':
                raise Conflict('transfer already switched')
            if state == 'switching':
                # A crashed switch owns the adjudication; copying cannot proceed.
                raise Conflict('switch in progress; call switch() to conclude it')

            work = 0

            # Phase 1: baseline services, keyset paged by name.
            if cursor_kind == 'services':
                while work + 2 <= limit:
                    with self.source._connect() as sdb:
                        if cursor_key is None:
                            item = sdb.execute('SELECT name,target FROM services WHERE tenant=? '
                                               'ORDER BY name LIMIT 1', (tenant,)).fetchone()
                        else:
                            item = sdb.execute('SELECT name,target FROM services WHERE tenant=? AND name>? '
                                               'ORDER BY name LIMIT 1', (tenant, cursor_key)).fetchone()
                    if item is None:
                        cursor_kind, cursor_key, cursor_seq = 'routes', None, None
                        break
                    name, target = item
                    tdb.execute('INSERT INTO services VALUES (?,?,?) ON CONFLICT(tenant,name) '
                                'DO UPDATE SET target=excluded.target', (tenant, name, target))
                    cursor_key = name
                    work += 2

            # Phase 2: baseline routes, keyset paged by path. Foreign keys stay
            # off because a half-copied graph is allowed to dangle temporarily.
            if cursor_kind == 'routes':
                while work + 2 <= limit:
                    with self.source._connect() as sdb:
                        if cursor_key is None:
                            item = sdb.execute('SELECT path,service FROM routes WHERE tenant=? '
                                               'ORDER BY path LIMIT 1', (tenant,)).fetchone()
                        else:
                            item = sdb.execute('SELECT path,service FROM routes WHERE tenant=? AND path>? '
                                               'ORDER BY path LIMIT 1', (tenant, cursor_key)).fetchone()
                    if item is None:
                        cursor_kind, cursor_key, cursor_seq = 'catchup', None, None
                        if ready_revision is None:
                            ready_revision = 0
                        break
                    path, service = item
                    tdb.execute('INSERT INTO routes VALUES (?,?,?) ON CONFLICT(tenant,path) '
                                'DO UPDATE SET service=excluded.service', (tenant, path, service))
                    cursor_key = path
                    work += 2

            # Phase 3: replay source change-log batches, one ledger row at a
            # time; a revision only becomes ready once its whole batch is in.
            if cursor_kind == 'catchup':
                while work + 2 <= limit:
                    with self.source._connect() as sdb:
                        source_revision = sdb.execute(
                            'SELECT COALESCE(MAX(revision),0) FROM _transfer_revisions WHERE tenant=?',
                            (tenant,)).fetchone()[0]
                        if ready_revision >= source_revision:
                            break
                        next_revision = ready_revision + 1
                        if cursor_seq is None:
                            detail = sdb.execute(
                                'SELECT revision,seq,kind,key,value FROM _transfer_log '
                                'WHERE tenant=? AND revision=? ORDER BY seq LIMIT 1',
                                (tenant, next_revision)).fetchone()
                        else:
                            detail = sdb.execute(
                                'SELECT revision,seq,kind,key,value FROM _transfer_log '
                                'WHERE tenant=? AND revision=? AND seq>? ORDER BY seq LIMIT 1',
                                (tenant, next_revision, cursor_seq)).fetchone()
                    if detail is None:
                        # The next revision exists but its ledger is not visible
                        # yet; keep the current ready candidate untouched.
                        break
                    revision, seq, kind, key, value = detail
                    if kind == 'service':
                        if value is None:
                            tdb.execute('DELETE FROM services WHERE tenant=? AND name=?', (tenant, key))
                        else:
                            tdb.execute('INSERT INTO services VALUES (?,?,?) ON CONFLICT(tenant,name) '
                                        'DO UPDATE SET target=excluded.target', (tenant, key, value))
                    else:
                        if value is None:
                            tdb.execute('DELETE FROM routes WHERE tenant=? AND path=?', (tenant, key))
                        else:
                            tdb.execute('INSERT INTO routes VALUES (?,?,?) ON CONFLICT(tenant,path) '
                                        'DO UPDATE SET service=excluded.service', (tenant, key, value))
                    work += 2
                    cursor_seq = seq
                    with self.source._connect() as sdb:
                        more = sdb.execute(
                            'SELECT 1 FROM _transfer_log WHERE tenant=? AND revision=? AND seq>? LIMIT 1',
                            (tenant, revision, seq)).fetchone() is not None
                    if not more:
                        # Whole batch replayed: the target now holds this revision.
                        tdb.execute('INSERT OR REPLACE INTO _transfer_revisions VALUES (?,?)',
                                    (tenant, revision))
                        ready_revision = revision
                        batch_count += 1
                        cursor_seq = None

            tdb.execute('UPDATE _transfer_registry SET state=?, ready_revision=?, cursor_kind=?, cursor_key=?, '
                        'batch_count=?, cursor_seq=? WHERE tenant=?',
                        ('active', ready_revision, cursor_kind, cursor_key, batch_count, cursor_seq, tenant))
            result = {'processed': work, 'ready_revision': ready_revision}
        # Commit has landed and the write lock is released before the callback.
        self._notify('advance', result['ready_revision'])
        return result

    # ------------------------------------------------------------------ switch
    def switch(self):
        """Publish the target when it holds a complete, up-to-date graph."""
        tenant = self.tenant
        with self.target._connect(write=True) as tdb:
            self.target._ensure_transfer_schema(tdb)
            row = tdb.execute('SELECT state,ready_revision FROM _transfer_registry WHERE tenant=?',
                              (tenant,)).fetchone()
            if row is None:
                raise Conflict('call begin() before switching this transfer')
            target_state, ready_revision = row
            if target_state == 'switched':
                # Idempotent re-call: this process performs no new transition.
                return 'target'
            if target_state == 'switching':
                # Resume a switch whose previous process died mid-protocol.
                return self._finish_switch(tdb, ready_revision)
            if ready_revision is None:
                return 'waiting'
            with self.source._connect() as sdb:
                source_revision = sdb.execute(
                    'SELECT COALESCE(MAX(revision),0) FROM _transfer_revisions WHERE tenant=?',
                    (tenant,)).fetchone()[0]
            if ready_revision < source_revision:
                return 'waiting'
            tdb.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?', ('switching', tenant))

        # Fence source writers; no target data is moved here, only adjudication.
        with self.source._connect(write=True) as sdb:
            srow = sdb.execute('SELECT state FROM _transfer_registry WHERE tenant=?', (tenant,)).fetchone()
            if srow is None:
                raise Conflict('source has no record of this transfer')
            source_state = srow[0]
            if source_state == 'switched':
                # Another process completed the protocol while we waited.
                with self.target._connect(write=True) as tdb2:
                    tdb2.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?',
                                 ('switched', tenant))
                self._notify('switch', ready_revision)
                return 'target'
            if source_state not in ('active', 'switching'):
                raise Conflict(f'unexpected source transfer state {source_state!r}')
            latest_source = sdb.execute(
                'SELECT COALESCE(MAX(revision),0) FROM _transfer_revisions WHERE tenant=?',
                (tenant,)).fetchone()[0]
            if latest_source != ready_revision:
                # A write slipped in before the fence: refuse the stale graph.
                sdb.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?', ('active', tenant))
                with self.target._connect(write=True) as tdb2:
                    tdb2.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?',
                                 ('active', tenant))
                return 'waiting'
            sdb.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?', ('switching', tenant))

        # Re-check under both fences, then install on the target.
        with self.target._connect(write=True) as tdb:
            return self._finish_switch(tdb, ready_revision)

    def _finish_switch(self, tdb, ready_revision):
        tenant = self.tenant
        with self.source._connect(write=True) as sdb:
            state = sdb.execute('SELECT state FROM _transfer_registry WHERE tenant=?',
                                (tenant,)).fetchone()[0]
            if state == 'switched':
                tdb.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?', ('switched', tenant))
                self._notify('switch', ready_revision)
                return 'target'
            latest_source = sdb.execute(
                'SELECT COALESCE(MAX(revision),0) FROM _transfer_revisions WHERE tenant=?',
                (tenant,)).fetchone()[0]
            if latest_source != ready_revision:
                sdb.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?', ('active', tenant))
                tdb.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?', ('active', tenant))
                return 'waiting'
            tdb.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?', ('switched', tenant))
            tdb.execute('UPDATE tenants SET installed_digest=? WHERE id=?', (_TRANSFER_DIGEST, tenant))
            # The target inherits the source revision line at the handoff.
            tdb.execute('INSERT OR REPLACE INTO _transfer_revisions VALUES (?,?)',
                        (tenant, ready_revision))
            sdb.execute('UPDATE _transfer_registry SET state=? WHERE tenant=?', ('switched', tenant))
        self._notify('switch', ready_revision)
        return 'target'


# ===========================================================================
# Shared-backend group admission and safe drain
# ===========================================================================
#
# The pool's durable work-identity state lives in the Catalog SQLite file
# alongside the published graph (tables prefixed ``_pool_``), so a fresh
# process that rebuilds ``BackendPool(Catalog(path), gate)`` sees every
# recorded identity, confirmed lease and drain fence.  Quota occupancy itself
# is committed independently by the caller-supplied ``gate``; the pool never
# asks the gate to participate in a Catalog transaction.

MAX_WORK_IDENTITIES = 512
MAX_ACTIVE_WORK_IDENTITIES = 128
MAX_POOL_SLOTS = 16
MAX_PATHS_PER_SLOT = 8
MAX_PLAN_ROUNDS = 3

POOL_STATE_TRYING = 'trying'        # an admit call is processing this identity
POOL_STATE_OPEN = 'open'            # recorded, never leased; same params may retry
POOL_STATE_LEASED = 'leased'         # a group lease is confirmed and held
POOL_STATE_RELEASING = 'releasing'   # release intent persisted, drops in flight
POOL_STATE_RELEASED = 'released'    # terminal: identity can never admit again


class BackendPool:
    """Acquire whole groups of backend connection leases and drain backends.

    ``catalog`` is the :class:`Catalog` holding the published tenant graph.
    ``gate`` is the cross-process backend quota adapter implementing
    ``available/usage/holdings/take/drop/close``.  One pool is paired with
    one gate (one physical backend group); both the Catalog file and the
    gate's own state file may be reopened by independent processes.
    """

    def __init__(self, catalog, gate):
        if not isinstance(catalog, Catalog):
            raise ValueError('catalog must be a Catalog instance')
        required = ('available', 'usage', 'holdings', 'take', 'drop', 'close')
        if gate is None or not all(callable(getattr(gate, name, None)) for name in required):
            raise ValueError('gate must implement available/usage/holdings/take/drop/close')
        self.catalog = catalog
        self.gate = gate
        with catalog._connect(write=True) as db:
            self._ensure_pool_schema(db)

    @staticmethod
    def _ensure_pool_schema(db):
        db.execute(
            'CREATE TABLE IF NOT EXISTS _pool_requests ('
            'tenant TEXT NOT NULL, request_id TEXT NOT NULL, '
            'groups_json TEXT NOT NULL, state TEXT NOT NULL, '
            'token TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 0, '
            'result_json TEXT, PRIMARY KEY (tenant, request_id))')
        # One row per confirmed connection slot.  The token is the unique
        # attempt identifier handed to the gate for every take/drop triple.
        db.execute(
            'CREATE TABLE IF NOT EXISTS _pool_leases ('
            'tenant TEXT NOT NULL, request_id TEXT NOT NULL, slot INTEGER NOT NULL, '
            'target TEXT NOT NULL, token TEXT NOT NULL, '
            'PRIMARY KEY (tenant, request_id, slot))')
        # Durable drain fence.  A row exists once drain() has started and is
        # never removed (the close is irreversible for this problem).
        db.execute(
            'CREATE TABLE IF NOT EXISTS _pool_drains ('
            'target TEXT PRIMARY KEY, closed INTEGER NOT NULL DEFAULT 0)')

    # ------------------------------------------------------------------ input
    @staticmethod
    def _validate_identity(tenant, request_id):
        if not _is_text(tenant):
            raise ValueError('tenant must be a 1..256 character string')
        if not _is_text(request_id):
            raise ValueError('request_id must be a 1..256 character string')

    @staticmethod
    def _validate_groups(groups):
        if not isinstance(groups, tuple) or not 1 <= len(groups) <= MAX_POOL_SLOTS:
            raise ValueError('groups must be a tuple of 1..%d slot tuples' % MAX_POOL_SLOTS)
        normalized = []
        for slot in groups:
            if not isinstance(slot, tuple) or not 1 <= len(slot) <= MAX_PATHS_PER_SLOT:
                raise ValueError('each slot must be a tuple of 1..%d candidate paths'
                                 % MAX_PATHS_PER_SLOT)
            paths = []
            for path in slot:
                if not _is_text(path):
                    raise ValueError('candidate paths must be 1..256 character strings')
                paths.append(path)
            normalized.append(tuple(paths))
        return tuple(normalized)

    @staticmethod
    def _groups_key(normalized):
        return json.dumps(normalized, separators=(',', ':'), ensure_ascii=True)

    @staticmethod
    def _new_token():
        return 'bp-' + uuid.uuid4().hex

    # ------------------------------------------------------------- resolution
    def _resolve_options(self, tenant, groups):
        """Resolve every candidate from one committed tenant graph read.

        Returns one tuple per slot containing the distinct catalog targets in
        the slot's input order.  Missing paths and empty targets are dropped;
        targets that are not open gate backends are filtered by the planner
        via ``gate.available()``.
        """
        with self.catalog._connect() as db:
            if db.execute('SELECT 1 FROM tenants WHERE id=?', (tenant,)).fetchone() is None:
                raise KeyError(tenant)
            graph = db.execute(
                'SELECT r.path, s.target FROM routes r '
                'JOIN services s ON r.tenant = s.tenant AND r.service = s.name '
                'WHERE r.tenant = ?', (tenant,)).fetchall()
        target_by_path = {}
        for path, target in graph:
            target_by_path.setdefault(path, target)
        options = []
        for slot in groups:
            unique_targets = []
            seen = set()
            for path in slot:
                target = target_by_path.get(path)
                if not isinstance(target, str) or not target or target in seen:
                    continue
                seen.add(target)
                unique_targets.append(target)
            options.append(tuple(unique_targets))
        return tuple(options)

    def _configured_targets(self, db):
        return {row[0] for row in db.execute(
            'SELECT DISTINCT target FROM services WHERE target IS NOT NULL')}

    # ----------------------------------------------------------------- admit
    def admit(self, tenant, request_id, groups):
        """Acquire the whole group of leases.

        Returns the target tuple in slot order, the persisted original result
        on identical retry, or ``None`` when no complete allocation exists.
        Raises :class:`Conflict` for identity/capacity-state violations and
        :class:`ValueError` for malformed input.  Backend I/O errors from the
        gate are propagated unchanged and may be repaired with :meth:`recover`.
        """
        self._validate_identity(tenant, request_id)
        normalized = self._validate_groups(groups)
        options = self._resolve_options(tenant, normalized)
        groups_key = self._groups_key(normalized)
        claim = self._claim_request(tenant, request_id, groups_key)
        if claim[0] == 'replay':
            return claim[1]
        return self._run_admit(tenant, request_id, options, claim[1])

    def _claim_request(self, tenant, request_id, groups_key):
        """Durably record the identity and claim this processing attempt.

        Returns ``('replay', result_tuple)`` for an already confirmed lease or
        ``('started', token)`` when this call owns a fresh ``trying`` attempt.
        """
        with self.catalog._connect(write=True) as db:
            self._ensure_pool_schema(db)
            row = db.execute(
                'SELECT groups_json, state, token, result_json, attempt '
                'FROM _pool_requests WHERE tenant=? AND request_id=?',
                (tenant, request_id)).fetchone()
            if row is not None:
                stored_groups, state, token, result_json, attempt = row
                if stored_groups != groups_key:
                    raise Conflict(
                        'work identity %r was already recorded with different groups'
                        % ((tenant, request_id),))
                if state == POOL_STATE_LEASED:
                    return ('replay', tuple(json.loads(result_json)))
                if state == POOL_STATE_RELEASED:
                    raise Conflict(
                        'work identity %r has already ended and cannot be admitted again'
                        % ((tenant, request_id),))
                if state in (POOL_STATE_TRYING, POOL_STATE_RELEASING):
                    raise Conflict(
                        'work identity %r is already being processed'
                        % ((tenant, request_id),))
                if state == POOL_STATE_OPEN:
                    active = db.execute(
                        'SELECT COUNT(*) FROM _pool_requests WHERE state IN (?,?,?)',
                        (POOL_STATE_TRYING, POOL_STATE_LEASED, POOL_STATE_RELEASING)).fetchone()[0]
                    if active >= MAX_ACTIVE_WORK_IDENTITIES:
                        raise Conflict('at most %d work identities may hold leases or be in progress'
                                       % MAX_ACTIVE_WORK_IDENTITIES)
                    attempt = int(attempt) + 1
                    token = self._new_token()
                    db.execute(
                        'UPDATE _pool_requests SET state=?, token=?, attempt=? '
                        'WHERE tenant=? AND request_id=?',
                        (POOL_STATE_TRYING, token, attempt, tenant, request_id))
                    return ('started', token)
                raise Conflict('unknown pool request state %r' % (state,))

            total = db.execute('SELECT COUNT(*) FROM _pool_requests').fetchone()[0]
            if total >= MAX_WORK_IDENTITIES:
                raise Conflict('at most %d distinct work identities are supported'
                               % MAX_WORK_IDENTITIES)
            active = db.execute(
                'SELECT COUNT(*) FROM _pool_requests WHERE state IN (?,?,?)',
                (POOL_STATE_TRYING, POOL_STATE_LEASED, POOL_STATE_RELEASING)).fetchone()[0]
            if active >= MAX_ACTIVE_WORK_IDENTITIES:
                raise Conflict('at most %d work identities may hold leases or be in progress'
                               % MAX_ACTIVE_WORK_IDENTITIES)
            token = self._new_token()
            db.execute(
                'INSERT INTO _pool_requests '
                '(tenant, request_id, groups_json, state, token, attempt, result_json) '
                'VALUES (?,?,?,?,?,?,NULL)',
                (tenant, request_id, groups_key, POOL_STATE_TRYING, token, 1))
            return ('started', token)

    @staticmethod
    def _solve_assignment(options, available):
        """Find a complete slot->target assignment under per-target free quota.

        Candidates have no priority: targets are expanded into ``free``
        indistinguishable capacity units and a classic augmenting-path Kuhn
        matching proves feasibility.  Returns the target tuple in slot order
        or ``None`` when the whole group cannot be placed.
        """
        units_by_target = {}
        unit_target = []
        for target, free in available.items():
            try:
                capacity = int(free)
            except (TypeError, ValueError):
                capacity = 0
            if capacity < 0:
                capacity = 0
            # The problem bounds physical capacity to 1..16; the clamp only
            # keeps a misbehaving adapter from exploding the matching graph.
            capacity = min(capacity, 1024)
            units = []
            for _ in range(capacity):
                uid = len(unit_target)
                unit_target.append(target)
                units.append(uid)
            units_by_target[target] = units

        match_unit = {}  # capacity unit id -> slot currently bound to it

        def augment(slot, seen):
            for target in options[slot]:
                for uid in units_by_target.get(target, ()):
                    if uid in seen:
                        continue
                    seen.add(uid)
                    occupied_slot = match_unit.get(uid)
                    if occupied_slot is None or augment(occupied_slot, seen):
                        match_unit[uid] = slot
                        return True
            return False

        for slot in range(len(options)):
            if not augment(slot, set()):
                return None
        assignment = [None] * len(options)
        for uid, slot in match_unit.items():
            assignment[slot] = unit_target[uid]
        if any(target is None for target in assignment):
            return None
        return tuple(assignment)

    def _run_admit(self, tenant, request_id, options, token):
        for _ in range(MAX_PLAN_ROUNDS):
            available = self.gate.available()
            plan = self._solve_assignment(options, available)
            if plan is None:
                # Structural infeasibility (missing/closed/full targets): the
                # attempt holds nothing, so the identity stays retryable.
                self._set_attempt_state(tenant, request_id, token, POOL_STATE_OPEN)
                return None

            acquired = []
            take_refused = False
            for slot, target in enumerate(plan):
                if self.gate.take(token, slot, target):
                    acquired.append((slot, target))
                    continue
                take_refused = True
                break

            if not take_refused:
                outcome = self._confirm_lease(tenant, request_id, plan, token)
                if outcome == 'leased':
                    return tuple(plan)
                # The drain fence (or lost ownership) rejected confirmation.
                # Undo every occupancy this attempt actually obtained so the
                # request leaves nothing behind.
                self._drop_acquired(token, acquired)
                self._set_attempt_state(tenant, request_id, token, POOL_STATE_OPEN)
                if outcome == 'drained':
                    return None
                raise Conflict(
                    'admit state for %r changed concurrently; retry the same work identity'
                    % ((tenant, request_id),))

            # A take was refused because quota/close changed between planning
            # and the write.  Release what this attempt already grabbed and
            # re-plan against the freshly committed backend state.
            self._drop_acquired(token, acquired)

        self._set_attempt_state(tenant, request_id, token, POOL_STATE_OPEN)
        raise Conflict('backend quota changed while admitting %r; retry the same work identity'
                       % ((tenant, request_id),))

    def _confirm_lease(self, tenant, request_id, plan, token):
        """Persist the confirmed lease after the drain fence check.

        Returns ``'leased'`` on success, ``'drained'`` when a selected target
        has been closed (directly on the gate or via :meth:`drain`), or
        ``'lost'`` if this process no longer owns the attempt row.
        """
        # Fast gate-level fence: a closed backend disappears from available().
        available = self.gate.available()
        if any(target not in available for target in plan):
            return 'drained'

        # The Catalog write lock serializes this confirmation against the
        # drain marker insert, giving a single linearization point for the
        # "closed before confirm" overlap.
        with self.catalog._connect(write=True) as db:
            self._ensure_pool_schema(db)
            drained = {row[0] for row in db.execute('SELECT target FROM _pool_drains')}
            if any(target in drained for target in plan):
                return 'drained'
            row = db.execute(
                'SELECT state, token FROM _pool_requests '
                'WHERE tenant=? AND request_id=?', (tenant, request_id)).fetchone()
            if row is None or row[0] != POOL_STATE_TRYING or row[1] != token:
                return 'lost'
            result_json = json.dumps(list(plan), separators=(',', ':'), ensure_ascii=True)
            db.execute(
                'UPDATE _pool_requests SET state=?, result_json=? '
                'WHERE tenant=? AND request_id=?',
                (POOL_STATE_LEASED, result_json, tenant, request_id))
            db.executemany(
                'INSERT INTO _pool_leases '
                '(tenant, request_id, slot, target, token) VALUES (?,?,?,?,?) '
                'ON CONFLICT(tenant, request_id, slot) DO UPDATE SET '
                'target=excluded.target, token=excluded.token',
                [(tenant, request_id, slot, target, token)
                 for slot, target in enumerate(plan)])
        return 'leased'

    def _set_attempt_state(self, tenant, request_id, token, state):
        with self.catalog._connect(write=True) as db:
            db.execute(
                'UPDATE _pool_requests SET state=?, result_json=NULL '
                'WHERE tenant=? AND request_id=? AND token=?',
                (state, tenant, request_id, token))

    def _drop_acquired(self, token, acquired):
        for slot, target in reversed(acquired):
            # drop is idempotent and missing triples are no-ops in the gate.
            self.gate.drop(token, slot, target)

    # ---------------------------------------------------------------- release
    def release(self, tenant, request_id):
        """End the lease of one work identity.

        Returns ``True`` for the call that completes the first durable release
        and ``False`` for a replay, an already-ended identity or one that never
        held a lease.  A crash between the release intent and the final commit
        is completed by a retry or by :meth:`recover`.
        """
        self._validate_identity(tenant, request_id)
        with self.catalog._connect(write=True) as db:
            row = db.execute(
                'SELECT state FROM _pool_requests WHERE tenant=? AND request_id=?',
                (tenant, request_id)).fetchone()
            if row is None:
                return False
            state = row[0]
            if state in (POOL_STATE_OPEN, POOL_STATE_TRYING, POOL_STATE_RELEASED):
                return False
            if state == POOL_STATE_LEASED:
                db.execute(
                    'UPDATE _pool_requests SET state=? '
                    'WHERE tenant=? AND request_id=? AND state=?',
                    (POOL_STATE_RELEASING, tenant, request_id, POOL_STATE_LEASED))
            bindings = db.execute(
                'SELECT slot, target, token FROM _pool_leases '
                'WHERE tenant=? AND request_id=? ORDER BY slot',
                (tenant, request_id)).fetchall()

        # All gate drops are committed independently; each is idempotent.
        for slot, target, token in bindings:
            self.gate.drop(token, slot, target)

        with self.catalog._connect(write=True) as db:
            cursor = db.execute(
                'UPDATE _pool_requests SET state=? '
                'WHERE tenant=? AND request_id=? AND state=?',
                (POOL_STATE_RELEASED, tenant, request_id, POOL_STATE_RELEASING))
            if cursor.rowcount == 0:
                # Another caller (or recover) already finished the release.
                return False
            db.execute('DELETE FROM _pool_leases WHERE tenant=? AND request_id=?',
                       (tenant, request_id))
        return True

    # ------------------------------------------------------------------ drain
    def drain(self, target):
        """Close one physical backend to new admissions and report its drain.

        Returns ``'draining'`` while actual gate usage is non-zero and
        ``'retired'`` once usage is zero and new takes are refused.  Repeated
        calls re-observe the result; the close is irreversible.  An unconfigured
        backend raises :class:`KeyError`.
        """
        if not _is_text(target):
            raise ValueError('target must be a 1..256 character string')
        with self.catalog._connect(write=True) as db:
            self._ensure_pool_schema(db)
            if target not in self._configured_targets(db):
                raise KeyError(target)
            # Durable fence first: confirmation transactions serialize on the
            # Catalog write lock against this insert.
            db.execute('INSERT OR IGNORE INTO _pool_drains(target, closed) VALUES (?, 0)',
                       (target,))

        # The gate close is its own committed result and never waits on the
        # Catalog or on a paused executor's return point.
        self.gate.close(target)

        with self.catalog._connect(write=True) as db:
            db.execute('UPDATE _pool_drains SET closed=1 WHERE target=?', (target,))

        if self.gate.usage(target) > 0:
            return 'draining'
        return 'retired'

    # ----------------------------------------------------------------- recover
    def recover(self):
        """Reconcile state after a failed process has been stopped.

        Called with no other process running admit/release/drain.  It releases
        gate occupancies from attempts that took quota but never became
        persistent leases, finishes started releases and closes, and leaves
        confirmed leases and their occupancies untouched.  Repeatable.

        Returns a small summary dict for observability.
        """
        summary = {
            'closed_drains': 0,
            'orphan_attempts': 0,
            'continued_releases': 0,
            'dropped_holdings': 0,
        }

        # Continue closes whose gate call did not durably finish.
        with self.catalog._connect(write=True) as db:
            self._ensure_pool_schema(db)
            open_drains = [row[0] for row in db.execute(
                'SELECT target FROM _pool_drains WHERE closed=0')]
        for target in open_drains:
            self.gate.close(target)
            with self.catalog._connect(write=True) as db:
                db.execute('UPDATE _pool_drains SET closed=1 WHERE target=?', (target,))
            summary['closed_drains'] += 1

        with self.catalog._connect() as db:
            trying = db.execute(
                'SELECT tenant, request_id, token FROM _pool_requests WHERE state=?',
                (POOL_STATE_TRYING,)).fetchall()
            releasing = db.execute(
                'SELECT tenant, request_id FROM _pool_requests WHERE state=?',
                (POOL_STATE_RELEASING,)).fetchall()
            release_bindings = {}
            for tenant, request_id in releasing:
                release_bindings[(tenant, request_id)] = db.execute(
                    'SELECT slot, target, token FROM _pool_leases '
                    'WHERE tenant=? AND request_id=? ORDER BY slot',
                    (tenant, request_id)).fetchall()

        # Actual occupancy is the authority for what an exited attempt left.
        holdings = self.gate.holdings()

        for tenant, request_id, token in trying:
            for tok, slot, target in holdings:
                if tok == token:
                    self.gate.drop(tok, slot, target)
                    summary['dropped_holdings'] += 1
            # The identity never obtained a persistent lease; the caller may
            # retry it with the original parameters.
            with self.catalog._connect(write=True) as db:
                db.execute(
                    'UPDATE _pool_requests SET state=?, result_json=NULL '
                    'WHERE tenant=? AND request_id=? AND state=?',
                    (POOL_STATE_OPEN, tenant, request_id, POOL_STATE_TRYING))
            summary['orphan_attempts'] += 1

        for (tenant, request_id), bindings in release_bindings.items():
            for slot, target, token in bindings:
                self.gate.drop(token, slot, target)
                summary['dropped_holdings'] += 1
            with self.catalog._connect(write=True) as db:
                db.execute(
                    'UPDATE _pool_requests SET state=? '
                    'WHERE tenant=? AND request_id=? AND state=?',
                    (POOL_STATE_RELEASED, tenant, request_id, POOL_STATE_RELEASING))
                db.execute('DELETE FROM _pool_leases WHERE tenant=? AND request_id=?',
                           (tenant, request_id))
            summary['continued_releases'] += 1

        return summary
