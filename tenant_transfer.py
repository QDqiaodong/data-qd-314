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


# ===========================================================================
# Tenant-scoped wave rollout of one shared service target
# ===========================================================================
#
# Several routes may reference one service name.  A release repoints the
# service's resolved target from ``old`` to ``new`` in ordered waves: each
# wave's paths must, in every committed graph, resolve wholly to the old or
# wholly to the new target, and waves cut over strictly in order with their
# owner's durable approval.  All rollout state (registration, approvals,
# effectiveness, the verified batch plan and cursor) lives in ``_wave_*``
# tables of the published Catalog file, so independent processes reopening
# the same SQLite file continue the same protocol and the write lock makes
# approval/effect linearizable.

WAVE_MIN_WAVES = 2
WAVE_MAX_WAVES = 3
WAVE_MIN_PATHS = 1
WAVE_MAX_PATHS = 16
WAVE_PLAN_MAX_STATES = 200000
WAVE_PLAN_MAX_STEPS = 512

WAVE_STATUS_ACTIVE = 'active'
WAVE_STATUS_BLOCKED = 'blocked'
WAVE_STATUS_COMPLETE = 'complete'
WAVE_GATE_CLEANUP = 'cleanup'


class _WavePlanLimit(RuntimeError):
    """Internal guard: the bounded planner explored more states than allowed."""


def _wave_temp_name(tenant, release_id, existing_services):
    digest = hashlib.sha1(
        ('wave-tmp\x00' + tenant + '\x00' + release_id).encode('utf-8')
    ).hexdigest()[:20]
    name = '_wave_tmp_' + digest
    suffix = 0
    while name in existing_services:
        suffix += 1
        name = '_wave_tmp_%s_%d' % (digest, suffix)
    return name


def _plan_wave_rollout(*, services, routes, service_name, old_target, new_target,
                       waves, tenant, release_id):
    """Find one executable batch sequence for a whole wave release.

    The search state only tracks what the online guarantees care about: the
    carrier service each participating path references, the mutable target of
    the original service and the existence/target of the single allowed
    temporary service.  Every search step is exactly one advance batch with at
    most ``MAX_BATCH_CHANGES`` record changes.  A successor is accepted only
    when every wave still resolves to one uniform target, effective waves never
    regress, and at most the current wave crosses in that batch (so the batch
    can be gated by that wave's approval).  The goal is the published final
    graph: every agreed path references the original service again, that
    service points at ``new_target`` and no temporary service remains.

    Returns the list of step dicts ``{'g': gate, 'ops': [[kind, key, value],
    ...]}`` (``kind`` is ``'s'`` for a service record or ``'r'`` for a route
    record; a service value of ``None`` deletes it), or ``None`` when no
    arrangement satisfies all constraints.
    """
    wave_path_lists = [tuple(paths) for _, paths in waves]
    all_paths = sorted({p for paths in wave_path_lists for p in paths})
    path_index = {p: i for i, p in enumerate(all_paths)}
    path_count = len(all_paths)
    wave_count = len(wave_path_lists)

    temp_name = _wave_temp_name(tenant, release_id, services)
    # Adding the one temp service is only possible while the tenant is below
    # the hard 128-service cap after the insert.
    can_add_temp = len(services) < MAX_GRAPH_ITEMS
    # Existing immutable services that already carry the old/new target.  Their
    # definitions and their own routes are never modified; wave paths may be
    # moved onto them as equivalent carriers.  All carriers sharing one target
    # are interchangeable (there is no per-service route quota), so one
    # representative per target class keeps the search small without losing
    # any feasible arrangement.
    old_carrier = next((n for n, target in sorted(services.items())
                        if n != service_name and target == old_target), None)
    new_carrier = next((n for n, target in sorted(services.items())
                        if n != service_name and target == new_target), None)
    fixed_target = dict(services)

    OLD, NEW = 0, 1

    def carrier_target(name, api_target, temp_state):
        if name == service_name:
            return old_target if api_target == OLD else new_target
        if name == temp_name:
            if temp_state == 0:  # absent
                return None
            return old_target if temp_state == 1 else new_target
        return fixed_target.get(name)

    def wave_vector(state):
        """Per-wave resolution as OLD/NEW; ``None`` if a wave is mixed/third."""
        locs, api_target, temp_state = state
        vector = []
        for paths in wave_path_lists:
            targets = set()
            for path in paths:
                targets.add(carrier_target(
                    locs[path_index[path]], api_target, temp_state))
            if len(targets) != 1:
                return None
            target = next(iter(targets))
            if target == old_target:
                vector.append(OLD)
            elif target == new_target:
                vector.append(NEW)
            else:
                return None
        return tuple(vector)

    def prefix_new(vector):
        k = 0
        while k < wave_count and vector[k] == NEW:
            k += 1
        return k

    def transition_allowed(parent_vector, child_vector):
        if child_vector is None:
            return False
        k_parent = prefix_new(parent_vector)
        k_child = prefix_new(child_vector)
        expected = (NEW,) * k_child + (OLD,) * (wave_count - k_child)
        if child_vector != expected:
            # Waves that crossed must be exactly an ordered prefix.
            return False
        if k_child < k_parent:
            # Effective waves keep the new target.
            return False
        if k_child > k_parent + 1:
            # One batch is gated by exactly one wave's approval.
            return False
        return True

    initial_locs = tuple(routes.get(path, service_name) for path in all_paths)
    initial_state = (initial_locs, OLD, 0)  # original service -> old target, temp absent

    def is_goal(state):
        locs, api_target, temp_state = state
        return (api_target == NEW and temp_state == 0
                and all(locs[i] == service_name for i in range(path_count)))

    def generate_actions(state):
        locs, api_target, temp_state = state
        parent_vector = wave_vector(state)
        current = prefix_new(parent_vector)
        gate = current if current < wave_count else WAVE_GATE_CLEANUP
        actions = []

        # 1) Flip the original service's target.
        next_api = NEW if api_target == OLD else OLD
        actions.append((
            (locs, next_api, temp_state),
            {'g': gate,
             'ops': [['s', service_name,
                       new_target if next_api == NEW else old_target]]},
        ))

        # 2) Temp service lifecycle: add with either target, flip, delete when
        #    no participating path still references it.
        if temp_state == 0:
            if can_add_temp:
                actions.append(((locs, api_target, 1),
                                {'g': gate, 'ops': [['s', temp_name, old_target]]}))
                actions.append(((locs, api_target, 2),
                                {'g': gate, 'ops': [['s', temp_name, new_target]]}))
        else:
            next_temp = 2 if temp_state == 1 else 1
            actions.append((
                (locs, api_target, next_temp),
                {'g': gate,
                 'ops': [['s', temp_name,
                           new_target if next_temp == 2 else old_target]]},
            ))
            if temp_name not in locs:
                actions.append(((locs, api_target, 0),
                                {'g': gate, 'ops': [['s', temp_name, None]]}))

        # 3) Move the maximal canonical chunk (up to eight paths of one wave
        #    sharing one source carrier) onto another carrier.  Moving a group
        #    of nine therefore decomposes into an eight-path batch followed by
        #    the remaining one-path batch; smaller arbitrary subsets add no
        #    feasible arrangement and only enlarge the search.  Paths inside a
        #    wave are interchangeable for the guarantees, so sorted prefixes
        #    are without loss of generality.
        carriers = [service_name]
        if old_carrier is not None:
            carriers.append(old_carrier)
        if new_carrier is not None:
            carriers.append(new_carrier)
        if temp_state != 0:
            carriers.append(temp_name)
        for paths in wave_path_lists:
            groups = {}
            for path in paths:
                source = locs[path_index[path]]
                groups.setdefault(source, []).append(path)
            for source, source_paths in groups.items():
                chunk_pool = sorted(source_paths)
                for destination in carriers:
                    if destination == source:
                        continue
                    size = min(MAX_BATCH_CHANGES, len(chunk_pool))
                    chunk = chunk_pool[:size]
                    next_locs = list(locs)
                    for path in chunk:
                        next_locs[path_index[path]] = destination
                    next_state = (tuple(next_locs), api_target, temp_state)
                    ops = [['r', path, destination] for path in chunk]
                    actions.append((next_state, {'g': gate, 'ops': ops}))
        return actions

    # Breadth-first search over batch states with parent pointers.  BFS returns
    # the shortest sequence of valid batches, which keeps the number of
    # advance calls small; exhausting the reachable graph is a sound
    # infeasibility verdict (the blocked case).  States are hashable
    # ``(location tuple, api target, temp state)`` values.
    parent = {initial_state: None}  # state -> (parent_state, step)
    depth = {initial_state: 0}
    queue = [initial_state]
    head = 0
    explored = 0
    goal_state = None
    while head < len(queue):
        state = queue[head]
        head += 1
        if is_goal(state):
            goal_state = state
            break
        explored += 1
        if explored > WAVE_PLAN_MAX_STATES:
            raise _WavePlanLimit('wave rollout planner exceeded its state budget')
        if depth[state] >= WAVE_PLAN_MAX_STEPS:
            continue

        parent_vector = wave_vector(state)
        for next_state, step in generate_actions(state):
            if next_state in parent:
                continue
            if not transition_allowed(parent_vector, wave_vector(next_state)):
                continue
            parent[next_state] = (state, step)
            depth[next_state] = depth[state] + 1
            queue.append(next_state)

    if goal_state is None:
        return None

    plan = []
    current = goal_state
    while parent[current] is not None:
        previous, step = parent[current]
        plan.append(step)
        current = previous
    plan.reverse()
    return plan


class WaveRollout:
    """Drive a分批 (batched) wave rollout of one tenant's shared service.

    Constructed against one published :class:`Catalog` file and a tenant ID.
    All protocol state is persisted in the Catalog SQLite file, so any number
    of independent processes may open ``WaveRollout(Catalog(path), tenant)``
    and call :meth:`begin`, :meth:`set_allowed` and :meth:`advance`; the
    SQLite write lock serializes approval and effect commits.
    """

    def __init__(self, catalog, tenant):
        if not isinstance(catalog, Catalog):
            raise ValueError('catalog must be a Catalog instance')
        if not _is_text(tenant):
            raise ValueError('tenant must be a 1..256 character string')
        self.catalog = catalog
        self.tenant = tenant
        with catalog._connect(write=True) as db:
            self._ensure_wave_schema(db)

    @staticmethod
    def _ensure_wave_schema(db):
        # One kept release record per tenant (the current one or the most
        # recently completed one); identity is (tenant, release_id).
        db.execute(
            'CREATE TABLE IF NOT EXISTS _wave_releases ('
            'tenant TEXT NOT NULL, release_id TEXT NOT NULL, '
            'service TEXT NOT NULL, old_target TEXT NOT NULL, '
            'new_target TEXT NOT NULL, params_json TEXT NOT NULL, '
            'status TEXT NOT NULL, plan_json TEXT, cursor INTEGER NOT NULL DEFAULT 0, '
            'PRIMARY KEY (tenant, release_id))')
        db.execute(
            'CREATE TABLE IF NOT EXISTS _wave_waves ('
            'tenant TEXT NOT NULL, release_id TEXT NOT NULL, '
            'wave_index INTEGER NOT NULL, wave_name TEXT NOT NULL, '
            'allowed INTEGER NOT NULL DEFAULT 0, '
            'effective INTEGER NOT NULL DEFAULT 0, '
            'PRIMARY KEY (tenant, release_id, wave_index))')
        db.execute(
            'CREATE TABLE IF NOT EXISTS _wave_paths ('
            'tenant TEXT NOT NULL, release_id TEXT NOT NULL, '
            'wave_index INTEGER NOT NULL, path TEXT NOT NULL, '
            'PRIMARY KEY (tenant, release_id, path))')

    # ------------------------------------------------------------------ begin
    @staticmethod
    def _validate_waves_shape(waves):
        if not isinstance(waves, tuple) or not (WAVE_MIN_WAVES <= len(waves) <= WAVE_MAX_WAVES):
            raise ValueError('waves must be an ordered tuple of 2..3 (wave, paths) pairs')
        normalized = []
        seen_names = set()
        seen_paths = set()
        for item in waves:
            if not isinstance(item, tuple) or len(item) != 2:
                raise ValueError('each wave must be a (wave_name, paths_tuple) pair')
            name, paths = item
            if not _is_text(name):
                raise ValueError('wave name must be a 1..256 character string')
            if name in seen_names:
                raise ValueError('wave names must be distinct')
            seen_names.add(name)
            if (not isinstance(paths, tuple)
                    or not (WAVE_MIN_PATHS <= len(paths) <= WAVE_MAX_PATHS)):
                raise ValueError('each wave must be a tuple of 1..16 paths')
            normalized_paths = []
            for path in paths:
                if not _is_text(path):
                    raise ValueError('wave paths must be 1..256 character strings')
                if path in seen_paths:
                    raise ValueError('every path must occur in exactly one wave')
                seen_paths.add(path)
                normalized_paths.append(path)
            normalized.append((name, tuple(normalized_paths)))
        return tuple(normalized)

    def begin(self, release_id, service, target, waves):
        """Register a release without touching the configuration body.

        Returns ``True`` for a new registration and ``False`` when the same
        ``release_id`` with identical parameters is replayed.  Same identity
        with different parameters or a new identity while an unfinished
        release is kept raises :class:`Conflict`.  A new ID may replace the
        tenant's most recently completed record.
        """
        if not _is_text(release_id):
            raise ValueError('release_id must be a 1..256 character string')
        if not _is_text(service):
            raise ValueError('service must be a 1..256 character string')
        if not isinstance(target, str) or not target:
            raise ValueError('target must be a nonempty string')
        normalized_waves = self._validate_waves_shape(waves)
        params = [service, target,
                  [[name, list(paths)] for name, paths in normalized_waves]]
        params_json = json.dumps(params, separators=(',', ':'), ensure_ascii=True)

        with self.catalog._connect(write=True) as db:
            self._ensure_wave_schema(db)
            existing = db.execute(
                'SELECT params_json FROM _wave_releases '
                'WHERE tenant=? AND release_id=?',
                (self.tenant, release_id)).fetchone()
            if existing is not None:
                # Identity replay is decided before graph re-validation: a
                # completed release has already moved the service to target.
                if existing[0] == params_json:
                    return False
                raise Conflict(
                    'release_id %r is already registered with different parameters'
                    % release_id)

            if db.execute('SELECT 1 FROM tenants WHERE id=?',
                          (self.tenant,)).fetchone() is None:
                raise KeyError(self.tenant)
            service_row = db.execute(
                'SELECT target FROM services WHERE tenant=? AND name=?',
                (self.tenant, service)).fetchone()
            if service_row is None:
                raise KeyError(service)
            old_target = service_row[0]
            if target == old_target:
                raise ValueError('the new target must differ from the service current target')

            referenced = {row[0] for row in db.execute(
                'SELECT path FROM routes WHERE tenant=? AND service=?',
                (self.tenant, service))}
            partition = set()
            for _, paths in normalized_waves:
                partition.update(paths)
            if partition != referenced:
                raise ValueError(
                    'wave paths must be disjoint and together exactly the paths '
                    'currently referencing service %r' % service)

            kept = db.execute(
                'SELECT release_id, status FROM _wave_releases WHERE tenant=?',
                (self.tenant,)).fetchone()
            if kept is not None:
                kept_id, kept_status = kept
                if kept_status != WAVE_STATUS_COMPLETE:
                    raise Conflict(
                        'tenant %r already keeps an unfinished release %r'
                        % (self.tenant, kept_id))
                # A completed record may be replaced by a new identity.
                db.execute('DELETE FROM _wave_paths WHERE tenant=? AND release_id=?',
                           (self.tenant, kept_id))
                db.execute('DELETE FROM _wave_waves WHERE tenant=? AND release_id=?',
                           (self.tenant, kept_id))
                db.execute('DELETE FROM _wave_releases WHERE tenant=? AND release_id=?',
                           (self.tenant, kept_id))

            db.execute(
                'INSERT INTO _wave_releases (tenant, release_id, service, old_target, '
                'new_target, params_json, status, plan_json, cursor) '
                'VALUES (?,?,?,?,?,?,?,?,?)',
                (self.tenant, release_id, service, old_target, target, params_json,
                 WAVE_STATUS_ACTIVE, None, 0))
            for index, (name, paths) in enumerate(normalized_waves):
                db.execute(
                    'INSERT INTO _wave_waves (tenant, release_id, wave_index, wave_name, '
                    'allowed, effective) VALUES (?,?,?,?,0,0)',
                    (self.tenant, release_id, index, name))
                db.executemany(
                    'INSERT INTO _wave_paths (tenant, release_id, wave_index, path) '
                    'VALUES (?,?,?,?)',
                    [(self.tenant, release_id, index, path) for path in paths])
            return True

    # ------------------------------------------------------------- set_allowed
    def set_allowed(self, release_id, wave, allowed):
        """Allow or withdraw one wave's release decision.

        Only the earliest wave that is not yet effective can be allowed.
        Same-value calls return ``False``; a durable change returns ``True``.
        Withdrawing an effective wave or allowing a wave that is not yet the
        earliest effective frontier raises :class:`Conflict`.  This entry
        never writes the configuration graph.
        """
        if not _is_text(release_id):
            raise ValueError('release_id must be a 1..256 character string')
        if not _is_text(wave):
            raise ValueError('wave must be a 1..256 character string')
        if type(allowed) is not bool:
            raise ValueError('allowed must be a boolean')

        with self.catalog._connect(write=True) as db:
            self._ensure_wave_schema(db)
            if db.execute(
                    'SELECT 1 FROM _wave_releases WHERE tenant=? AND release_id=?',
                    (self.tenant, release_id)).fetchone() is None:
                raise KeyError(release_id)
            wave_rows = db.execute(
                'SELECT wave_index, wave_name, allowed, effective '
                'FROM _wave_waves WHERE tenant=? AND release_id=? ORDER BY wave_index',
                (self.tenant, release_id)).fetchall()
            target = next((row for row in wave_rows if row[1] == wave), None)
            if target is None:
                raise KeyError(wave)
            index, _name, is_allowed, effective = target

            if effective:
                if allowed:
                    # Repeated approval of an already effective wave is a no-op.
                    return False
                raise Conflict('effective wave %r cannot be withdrawn' % wave)

            earliest = next((row for row in wave_rows if not row[3]), None)
            if earliest is None or earliest[0] != index:
                raise Conflict(
                    'only the earliest wave that is not fully effective may be allowed')

            new_value = 1 if allowed else 0
            if new_value == is_allowed:
                return False
            db.execute(
                'UPDATE _wave_waves SET allowed=? '
                'WHERE tenant=? AND release_id=? AND wave_index=?',
                (new_value, self.tenant, release_id, index))
            return True

    # ----------------------------------------------------------------- advance
    def _wave_definitions(self, db, release_id):
        rows = db.execute(
            'SELECT wave_index, wave_name FROM _wave_waves '
            'WHERE tenant=? AND release_id=? ORDER BY wave_index',
            (self.tenant, release_id)).fetchall()
        definitions = []
        for index, name in rows:
            paths = tuple(row[0] for row in db.execute(
                'SELECT path FROM _wave_paths '
                'WHERE tenant=? AND release_id=? AND wave_index=? ORDER BY path',
                (self.tenant, release_id, index)))
            definitions.append((name, paths))
        return tuple(definitions)

    @staticmethod
    def _apply_wave_step(db, tenant, step):
        for kind, key, value in step['ops']:
            if kind == 's':
                if value is None:
                    db.execute('DELETE FROM services WHERE tenant=? AND name=?',
                                (tenant, key))
                else:
                    db.execute(
                        'INSERT INTO services (tenant, name, target) VALUES (?,?,?) '
                        'ON CONFLICT(tenant, name) DO UPDATE SET target=excluded.target',
                        (tenant, key, value))
            elif kind == 'r':
                if value is None:
                    db.execute('DELETE FROM routes WHERE tenant=? AND path=?',
                               (tenant, key))
                else:
                    db.execute(
                        'INSERT INTO routes (tenant, path, service) VALUES (?,?,?) '
                        'ON CONFLICT(tenant, path) DO UPDATE SET service=excluded.service',
                        (tenant, key, value))
            else:  # pragma: no cover - plan internal format
                raise ValueError('unknown wave plan operation %r' % (kind,))

    def _refresh_effective(self, db, release_id, new_target):
        """Mark waves whose every path now resolves to the release target."""
        target_of_path = dict(db.execute(
            'SELECT r.path, s.target FROM routes r '
            'JOIN services s ON r.tenant = s.tenant AND r.service = s.name '
            'WHERE r.tenant=?', (self.tenant,)))
        indexes = [row[0] for row in db.execute(
            'SELECT wave_index FROM _wave_waves WHERE tenant=? AND release_id=?',
            (self.tenant, release_id))]
        for index in indexes:
            paths = [row[0] for row in db.execute(
                'SELECT path FROM _wave_paths '
                'WHERE tenant=? AND release_id=? AND wave_index=?',
                (self.tenant, release_id, index))]
            if paths and all(target_of_path.get(path) == new_target for path in paths):
                db.execute(
                    'UPDATE _wave_waves SET effective=1 '
                    'WHERE tenant=? AND release_id=? AND wave_index=? AND effective=0',
                    (self.tenant, release_id, index))

    def advance(self, release_id):
        """Push the release forward by at most one configuration batch.

        Returns ``'waiting'`` when the next wave has no current approval (the
        graph is untouched), ``'blocked'`` when the whole release has no
        feasible arrangement after the first approval (graph untouched),
        ``'progressed'`` after committing one batch while the final graph is
        not yet reached, or ``'complete'`` once the final graph is committed
        (repeated calls are idempotent).
        """
        if not _is_text(release_id):
            raise ValueError('release_id must be a 1..256 character string')

        with self.catalog._connect(write=True) as db:
            self._ensure_wave_schema(db)
            record = db.execute(
                'SELECT service, old_target, new_target, status, plan_json, cursor '
                'FROM _wave_releases WHERE tenant=? AND release_id=?',
                (self.tenant, release_id)).fetchone()
            if record is None:
                raise KeyError(release_id)
            service, old_target, new_target, status, plan_json, cursor = record

            if status == WAVE_STATUS_COMPLETE:
                return 'complete'
            if status == WAVE_STATUS_BLOCKED:
                return WAVE_STATUS_BLOCKED

            wave_rows = db.execute(
                'SELECT wave_index, wave_name, allowed, effective '
                'FROM _wave_waves WHERE tenant=? AND release_id=? ORDER BY wave_index',
                (self.tenant, release_id)).fetchall()

            if plan_json is None:
                # Planning (and the blocked verdict) is only attempted once an
                # earliest non-effective wave carries a current approval.
                if not any(is_allowed and not effective
                           for _idx, _name, is_allowed, effective in wave_rows):
                    return 'waiting'

                services = dict(db.execute(
                    'SELECT name, target FROM services WHERE tenant=?',
                    (self.tenant,)))
                routes = dict(db.execute(
                    'SELECT path, service FROM routes WHERE tenant=?',
                    (self.tenant,)))
                definitions = self._wave_definitions(db, release_id)
                try:
                    plan = _plan_wave_rollout(
                        services=services, routes=routes, service_name=service,
                        old_target=old_target, new_target=new_target,
                        waves=definitions, tenant=self.tenant, release_id=release_id)
                except _WavePlanLimit:
                    # Never guess: surface the internal bound rather than
                    # misreporting a feasible release as blocked.
                    raise
                if plan is None:
                    db.execute(
                        'UPDATE _wave_releases SET status=? '
                        'WHERE tenant=? AND release_id=?',
                        (WAVE_STATUS_BLOCKED, self.tenant, release_id))
                    return WAVE_STATUS_BLOCKED
                db.execute(
                    'UPDATE _wave_releases SET plan_json=?, cursor=0 '
                    'WHERE tenant=? AND release_id=?',
                    (json.dumps(plan, separators=(',', ':')), self.tenant, release_id))
                plan_cursor = 0
            else:
                plan = json.loads(plan_json)
                plan_cursor = cursor

            if plan_cursor >= len(plan):
                db.execute(
                    'UPDATE _wave_releases SET status=? WHERE tenant=? AND release_id=?',
                    (WAVE_STATUS_COMPLETE, self.tenant, release_id))
                return 'complete'

            step = plan[plan_cursor]
            gate = step.get('g', WAVE_GATE_CLEANUP)
            if isinstance(gate, int):
                gate_row = wave_rows[gate]
                if not gate_row[2]:  # allowed flag
                    return 'waiting'

            # One batch per call; the immediate write lock serializes this
            # approval check and the effect commit against set_allowed.
            self._apply_wave_step(db, self.tenant, step)
            self._refresh_effective(db, release_id, new_target)

            next_cursor = plan_cursor + 1
            finished = next_cursor >= len(plan)
            db.execute(
                'UPDATE _wave_releases SET cursor=?, status=? '
                'WHERE tenant=? AND release_id=?',
                (next_cursor,
                 WAVE_STATUS_COMPLETE if finished else WAVE_STATUS_ACTIVE,
                 self.tenant, release_id))
            return 'complete' if finished else 'progressed'


# ===========================================================================
# Three-disk erasure-coded configuration archive
# ===========================================================================
#
# A configuration body is split into two data shards D0, D1 plus one parity
# shard P = D0 XOR D1, one stripe at a time.  Any single shard can be rebuilt
# from the other two, so losing any one of the three disks leaves the archive
# recoverable.  Every stored block carries its length and SHA-256 digest in
# the SQLite index, so a block that comes back with the right length but the
# wrong bytes is detected instead of being trusted.  The body and the coded
# blocks live only on the three stores; the index holds layout, lengths,
# digests and progress metadata but never the configuration text itself.

ARCHIVE_STORE_COUNT = 3
ARCHIVE_BLOCK_SIZE = 256          # every coded block is at most this many bytes
ARCHIVE_MAX_BACKUPS = 8
ARCHIVE_MAX_REPAIRS = 24
REPAIR_MIN_LIMIT = 1024
REPAIR_MAX_LIMIT = 16384

ARCHIVE_STATUS_SAVING = 'saving'
ARCHIVE_STATUS_COMPLETE = 'complete'
REPAIR_STATUS_FILLING = 'filling'
REPAIR_STATUS_VERIFYING = 'verifying'
REPAIR_STATUS_COMPLETE = 'complete'


def _xor_bytes(left, right, size):
    return bytes(a ^ b for a, b in zip(left.ljust(size, b'\x00'), right.ljust(size, b'\x00')))


def _validate_snapshot(snapshot):
    """Validate the externally supplied graph shape and size.

    Mirrors the static-installation rules: sequences of unique text pairs, at
    most :data:`MAX_GRAPH_ITEMS` of each kind, and every route referencing a
    service inside the same snapshot.
    """
    if not isinstance(snapshot, Snapshot):
        raise ValueError('snapshot must be a Snapshot instance')
    if not _is_text(snapshot.tenant):
        raise ValueError('snapshot tenant must be a 1..%d character string' % MAX_TEXT_LEN)
    for label, rows in (('services', snapshot.services), ('routes', snapshot.routes)):
        if not isinstance(rows, tuple):
            raise ValueError('snapshot %s must be a tuple of text pairs' % label)
        if len(rows) > MAX_GRAPH_ITEMS:
            raise ValueError('a snapshot holds at most %d %s' % (MAX_GRAPH_ITEMS, label))
        seen = set()
        for row in rows:
            if not isinstance(row, tuple) or len(row) != 2:
                raise ValueError('each %s entry must be a text pair' % label)
            key, value = row
            if not _is_text(key) or not _is_text(value):
                raise ValueError('snapshot %s keys and values must be 1..%d character strings'
                                 % (label, MAX_TEXT_LEN))
            if key in seen:
                raise ValueError('duplicate %s key %r in snapshot' % (label, key))
            seen.add(key)
    services = {name for name, _target in snapshot.services}
    for _path, service in snapshot.routes:
        if service not in services:
            raise ValueError('route references missing service %r' % service)


def _archive_body(snapshot):
    """The canonical ASCII body, byte-identical to Snapshot.digest's input."""
    data = json.dumps((snapshot.tenant, tuple(sorted(snapshot.services)),
                       tuple(sorted(snapshot.routes))),
                      separators=(',', ':'), ensure_ascii=True)
    return data.encode('ascii')


class BackupArchive:
    """Erasure-coded, resumable configuration archive on three independent disks.

    ``index_path`` names a standalone local SQLite file holding only metadata.
    ``stores`` maps the three disk names to objects implementing
    ``get(backup_id, key) -> bytes`` (missing block raises :class:`KeyError`,
    inaccessible disk raises :class:`OSError`) and
    ``put(backup_id, key, data)`` (atomic replacement; an :class:`OSError`
    may still mean the block landed).  An independently reopened
    :class:`BackupArchive` against the same index and disk names resumes any
    unfinished save or repair.
    """

    def __init__(self, index_path, stores):
        if not isinstance(stores, dict) or len(stores) != ARCHIVE_STORE_COUNT:
            raise ValueError('stores must be a dict naming exactly %d independent disks'
                             % ARCHIVE_STORE_COUNT)
        if any(not _is_text(name) for name in stores):
            raise ValueError('store names must be 1..%d character strings' % MAX_TEXT_LEN)
        for name, store in stores.items():
            if not all(callable(getattr(store, method, None)) for method in ('get', 'put')):
                raise ValueError('store %r must implement get and put' % name)
        self.index_path = os.fspath(index_path)
        self.stores = dict(stores)
        self.store_names = tuple(sorted(stores))
        with self._index(write=True) as db:
            db.execute(
                'CREATE TABLE IF NOT EXISTS _archive_backups ('
                'backup_id TEXT PRIMARY KEY, status TEXT NOT NULL, digest TEXT NOT NULL, '
                'body_len INTEGER NOT NULL, stores_json TEXT NOT NULL, next_seq INTEGER NOT NULL, '
                'unit_count INTEGER NOT NULL)')
            db.execute(
                'CREATE TABLE IF NOT EXISTS _archive_blocks ('
                'backup_id TEXT NOT NULL, store_name TEXT NOT NULL, seq INTEGER NOT NULL, '
                'key TEXT NOT NULL, length INTEGER NOT NULL, digest TEXT NOT NULL, '
                'PRIMARY KEY (backup_id, store_name, seq))')
            db.execute(
                'CREATE TABLE IF NOT EXISTS _archive_repairs ('
                'repair_id TEXT PRIMARY KEY, backup_id TEXT NOT NULL, store_name TEXT NOT NULL, '
                'status TEXT NOT NULL, fill_cursor INTEGER NOT NULL, verify_cursor INTEGER NOT NULL)')

    @contextmanager
    def _index(self, *, write=False):
        with closing(sqlite3.connect(self.index_path, timeout=30)) as db:
            db.execute('PRAGMA foreign_keys=ON')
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

    # ------------------------------------------------------------------ layout
    @staticmethod
    def _plan_shards(body):
        """Return ``(d0, d1, parity)`` block lists for one canonical body."""
        n = len(body)
        half = (n + 1) // 2
        d0 = body[:half]
        d1 = body[half:]
        block = ARCHIVE_BLOCK_SIZE
        data0 = [d0[i:i + block] for i in range(0, len(d0), block)]
        data1 = [d1[i:i + block] for i in range(0, len(d1), block)]
        unit_count = max(len(data0), len(data1), 1)
        data0 += [b''] * (unit_count - len(data0))
        data1 += [b''] * (unit_count - len(data1))
        parity = [_xor_bytes(data0[i], data1[i], block)
                  [:max(len(data0[i]), len(data1[i]))]
                  for i in range(unit_count)]
        return data0, data1, parity, unit_count

    def _key(self, backup_id, seq):
        return 'blk-%06d' % seq

    # -------------------------------------------------------------------- save
    def save(self, backup_id, snapshot):
        """Persist one snapshot across the three disks.

        Returns ``True`` for the first completed save and ``False`` for a
        replay of an already completed, identical archive without touching the
        disks.  A registered identity presented with different content raises
        :class:`Conflict`; malformed snapshots raise :class:`ValueError`.  A
        store :class:`OSError` is reported unchanged while the identity and
        every already-landed block are kept, so retrying the same snapshot
        finishes the job.
        """
        if not _is_text(backup_id):
            raise ValueError('backup_id must be a 1..%d character string' % MAX_TEXT_LEN)
        _validate_snapshot(snapshot)
        normalized = Snapshot(snapshot.tenant, tuple(sorted(snapshot.services)),
                              tuple(sorted(snapshot.routes)))
        digest = normalized.digest
        body = _archive_body(normalized)

        data0, data1, parity, planned_units = self._plan_shards(body)
        planned_blocks = (data0, data1, parity)

        with self._index(write=True) as db:
            row = db.execute('SELECT status, digest FROM _archive_backups WHERE backup_id=?',
                             (backup_id,)).fetchone()
            if row is not None:
                status, existing_digest = row
                if existing_digest != digest:
                    raise Conflict('backup_id %r is already registered with different content'
                                   % backup_id)
                if status == ARCHIVE_STATUS_COMPLETE:
                    return False
            else:
                if db.execute('SELECT COUNT(*) FROM _archive_backups').fetchone()[0] >= ARCHIVE_MAX_BACKUPS:
                    raise Conflict('at most %d distinct backup identities are supported'
                                   % ARCHIVE_MAX_BACKUPS)
                unit_count = planned_units
                # The role assignment (which disk holds data0, data1, parity)
                # is part of the durable layout: restoring must never infer the
                # body-half order from the store names' sort order.
                role_map = {name: role for role, name in enumerate(self.store_names)}
                stores_json = json.dumps(
                    [[name, role_map[name]] for name in self.store_names],
                    separators=(',', ':'), ensure_ascii=True)
                db.execute(
                    'INSERT INTO _archive_backups VALUES (?,?,?,?,?,0,?)',
                    (backup_id, ARCHIVE_STATUS_SAVING, digest, len(body), stores_json,
                     unit_count))
                for store_index, name in enumerate(self.store_names):
                    for seq, chunk in enumerate(planned_blocks[store_index]):
                        db.execute(
                            'INSERT INTO _archive_blocks VALUES (?,?,?,?,?,?)',
                            (backup_id, name, seq, self._key(backup_id, seq), len(chunk),
                             hashlib.sha256(chunk).hexdigest()))

        # Block writes happen outside index transactions; the durable cursor
        # only advances once all three puts of one stripe have returned.
        while True:
            with self._index(write=True) as db:
                next_seq, unit_count = db.execute(
                    'SELECT next_seq, unit_count FROM _archive_backups WHERE backup_id=?',
                    (backup_id,)).fetchone()
                if next_seq >= unit_count:
                    db.execute('UPDATE _archive_backups SET status=? WHERE backup_id=?',
                               (ARCHIVE_STATUS_COMPLETE, backup_id))
                    return True
                plan = db.execute(
                    'SELECT store_name, seq, key FROM _archive_blocks '
                    'WHERE backup_id=? AND seq=? ORDER BY store_name',
                    (backup_id, next_seq)).fetchall()
            for store_index, (name, seq, key) in enumerate(plan):
                self.stores[name].put(backup_id, key, planned_blocks[store_index][seq])
            with self._index(write=True) as db:
                db.execute('UPDATE _archive_backups SET next_seq=? WHERE backup_id=?',
                           (next_seq + 1, backup_id))

    # ----------------------------------------------------------------- restore
    def _backup_layout(self, db, backup_id):
        """Return ``(role_names, role_by_name)`` for a registered backup.

        ``role_names`` lists disk names in shard role order (data0, data1,
        parity); the index stores that assignment explicitly so body-half
        ordering never depends on lexicographic disk names.
        """
        row = db.execute('SELECT stores_json FROM _archive_backups WHERE backup_id=?',
                         (backup_id,)).fetchone()
        if row is None:
            raise KeyError(backup_id)
        entries = json.loads(row[0])
        if entries and isinstance(entries[0], str):
            # Layout written by an early in-memory prototype: roles follow order.
            ordered = [(name, index) for index, name in enumerate(entries)]
        else:
            ordered = [(name, int(role)) for name, role in entries]
        present = {name for name, _role in ordered}
        if present != set(self.store_names) or len(ordered) != ARCHIVE_STORE_COUNT:
            raise ValueError('archive stores do not match the disks registered for %r'
                             % backup_id)
        ordered.sort(key=lambda item: item[1])
        role_names = tuple(name for name, _role in ordered)
        role_by_name = {name: role for name, role in ordered}
        return role_names, role_by_name

    def _backup_names(self, db, backup_id):
        return self._backup_layout(db, backup_id)[0]

    @staticmethod
    def _reconstruct(verified, names, expected, block):
        """Rebuild every shard position from whatever pair is verifiable.

        ``expected`` supplies the authoritative block length for every shard
        position so XOR results are trimmed back to the exact stored length;
        each rebuilt block is checked against the index digest by the caller.
        """
        positions = max(len(expected[name]) for name in names)
        rebuilt = {name: [None] * positions for name in names}
        n0, n1, np = names[0], names[1], names[2]
        for seq in range(positions):
            a = verified[n0].get(seq)
            b = verified[n1].get(seq)
            c = verified[np].get(seq)
            if a is not None and b is not None:
                rebuilt[n0][seq] = a
                rebuilt[n1][seq] = b
                rebuilt[np][seq] = _xor_bytes(a, b, block)
            elif a is not None and c is not None:
                rebuilt[n0][seq] = a
                rebuilt[np][seq] = c
                rebuilt[n1][seq] = _xor_bytes(a, c, block)
            elif b is not None and c is not None:
                rebuilt[n1][seq] = b
                rebuilt[np][seq] = c
                rebuilt[n0][seq] = _xor_bytes(b, c, block)
            # XOR outputs span the full stripe width; trim each shard back to
            # the exact length it was stored with (empty tail blocks included).
            for name in names:
                part = rebuilt[name][seq]
                if part is None:
                    continue
                wanted_len = expected[name][seq][1]
                rebuilt[name][seq] = part[:wanted_len]
        return rebuilt

    def restore(self, backup_id, catalog):
        """Verify and install one archived graph into ``catalog``.

        A disk that is inaccessible, missing or returns corrupted bytes is
        treated as failed; as long as the other two disks verify, the exact
        body is reconstructed and its SHA-256 digest is checked before
        anything is installed.  Failure to verify and rebuild a complete body
        raises :class:`ValueError` and leaves the destination catalog
        untouched.  Unknown or unfinished archives raise :class:`KeyError`.
        """
        if not isinstance(catalog, Catalog):
            raise ValueError('catalog must be a Catalog instance')
        if not _is_text(backup_id):
            raise ValueError('backup_id must be a 1..%d character string' % MAX_TEXT_LEN)
        with self._index() as db:
            meta = db.execute(
                'SELECT status, digest, body_len, unit_count FROM _archive_backups WHERE backup_id=?',
                (backup_id,)).fetchone()
            if meta is None:
                raise KeyError(backup_id)
            status, wanted_digest, body_len, unit_count = meta
            if status != ARCHIVE_STATUS_COMPLETE:
                raise KeyError(backup_id)
            names = self._backup_names(db, backup_id)
            layout = {name: {} for name in names}
            for name, seq, key, length, digest in db.execute(
                    'SELECT store_name, seq, key, length, digest FROM _archive_blocks '
                    'WHERE backup_id=? ORDER BY store_name, seq', (backup_id,)):
                layout[name][seq] = (key, length, digest)

        # One read per expected block; bad length/content disqualifies a disk,
        # never silently substitutes a block that merely looks plausible.
        verified = {name: {} for name in names}
        failed_disks = set()
        for name in names:
            store = self.stores[name]
            try:
                for seq, (key, length, digest) in sorted(layout[name].items()):
                    try:
                        data = store.get(backup_id, key)
                    except KeyError:
                        failed_disks.add(name)
                        break
                    if not isinstance(data, bytes) or len(data) != length \
                            or hashlib.sha256(data).hexdigest() != digest:
                        failed_disks.add(name)
                        break
                    verified[name][seq] = data
            except OSError:
                failed_disks.add(name)

        expected = {name: [layout[name].get(seq) for seq in range(unit_count)]
                    for name in names}
        rebuilt = self._reconstruct(verified, names, expected, ARCHIVE_BLOCK_SIZE)
        if any(part is None for name in names for part in rebuilt[name]):
            raise ValueError('archive %r cannot be verified and rebuilt from the available disks'
                             % backup_id)
        # Every rebuilt block must match the index's own length and digest, so
        # a single undetected wrong byte still cannot reach the destination.
        for name in names:
            for seq, part in enumerate(rebuilt[name]):
                block_len, block_digest = expected[name][seq][1], expected[name][seq][2]
                if len(part) != block_len or hashlib.sha256(part).hexdigest() != block_digest:
                    raise ValueError('archive %r block verification failed on disk %r'
                                     % (backup_id, name))
        data0 = b''.join(rebuilt[names[0]])
        data1 = b''.join(rebuilt[names[1]])
        body = data0 + data1
        if len(body) != body_len or hashlib.sha256(body).hexdigest() != wanted_digest:
            raise ValueError('archive %r failed end-to-end content verification' % backup_id)
        try:
            payload = json.loads(body.decode('ascii'))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError('archive %r does not decode to a valid snapshot' % backup_id) from exc
        try:
            tenant, services, routes = payload
            snapshot = Snapshot(tenant, tuple(tuple(pair) for pair in services),
                                tuple(tuple(pair) for pair in routes))
        except (TypeError, ValueError) as exc:
            raise ValueError('archive %r has an invalid snapshot shape' % backup_id) from exc
        _validate_snapshot(snapshot)
        if snapshot.digest != wanted_digest:
            raise ValueError('archive %r digest mismatch after reconstruction' % backup_id)
        return catalog.install(snapshot)

    # ------------------------------------------------------------------ repair
    def repair(self, backup_id, store_name, repair_id, limit):
        """Refill one replaced, empty disk in bounded, resumable calls.

        Only blocks of ``backup_id`` on the disk named ``store_name`` are
        written; the two unchanged disks are read but never modified.  Returns
        ``(processed, complete)`` where ``processed`` counts bytes actually
        returned by ``get`` and bytes handed to ``put`` during this call only.
        A crashed call, including a put that landed without returning, is
        resumed by reopening the index and reusing the same ``repair_id``;
        the completed replay returns ``(0, True)``.
        """
        if not _is_text(repair_id):
            raise ValueError('repair_id must be a 1..%d character string' % MAX_TEXT_LEN)
        if not _is_text(backup_id):
            raise ValueError('backup_id must be a 1..%d character string' % MAX_TEXT_LEN)
        if not _is_text(store_name):
            raise ValueError('store_name must be a 1..%d character string' % MAX_TEXT_LEN)
        if not _is_int(limit) or not REPAIR_MIN_LIMIT <= limit <= REPAIR_MAX_LIMIT:
            raise ValueError('limit must be an integer in %d..%d (booleans are rejected)'
                             % (REPAIR_MIN_LIMIT, REPAIR_MAX_LIMIT))

        with self._index(write=True) as db:
            meta = db.execute(
                'SELECT status, stores_json, unit_count FROM _archive_backups WHERE backup_id=?',
                (backup_id,)).fetchone()
            if meta is None:
                raise KeyError(backup_id)
            backup_status, _stores_json, unit_count = meta
            if backup_status != ARCHIVE_STATUS_COMPLETE:
                raise KeyError(backup_id)
            names = self._backup_names(db, backup_id)
            if store_name not in names:
                raise KeyError(store_name)
            other_names = [name for name in names if name != store_name]

            existing = db.execute(
                'SELECT backup_id, store_name, status FROM _archive_repairs WHERE repair_id=?',
                (repair_id,)).fetchone()
            active = db.execute(
                'SELECT repair_id FROM _archive_repairs WHERE backup_id=? AND status != ?',
                (backup_id, REPAIR_STATUS_COMPLETE)).fetchall()
            if existing is not None:
                if existing[0] != backup_id or existing[1] != store_name:
                    raise Conflict('repair_id %r is already registered with different parameters'
                                   % repair_id)
                if existing[2] == REPAIR_STATUS_COMPLETE:
                    return (0, True)
                if any(rid != repair_id for (rid,) in active):
                    raise Conflict('another repair of backup %r is already in progress'
                                   % backup_id)
                status, fill_cursor, verify_cursor = db.execute(
                    'SELECT status, fill_cursor, verify_cursor FROM _archive_repairs '
                    'WHERE repair_id=?', (repair_id,)).fetchone()
            else:
                if active:
                    raise Conflict('another repair of backup %r is already in progress'
                                   % backup_id)
                if db.execute('SELECT COUNT(*) FROM _archive_repairs').fetchone()[0] \
                        >= ARCHIVE_MAX_REPAIRS:
                    raise Conflict('at most %d distinct repair identities are supported'
                                   % ARCHIVE_MAX_REPAIRS)
                status, fill_cursor, verify_cursor = REPAIR_STATUS_FILLING, 0, 0
                db.execute('INSERT INTO _archive_repairs VALUES (?,?,?,?,?,0)',
                           (repair_id, backup_id, store_name, status, fill_cursor))

        target = self.stores[store_name]
        sources = [self.stores[name] for name in other_names]
        block = ARCHIVE_BLOCK_SIZE
        # One block costs two source reads plus one target write, all bounded
        # by the block size, so 3 * block_size always fits in the minimum limit.
        unit_cost = 3 * block
        processed = 0

        while processed + unit_cost <= limit:
            with self._index(write=True) as db:
                row = db.execute(
                    'SELECT status, fill_cursor, verify_cursor FROM _archive_repairs '
                    'WHERE repair_id=?', (repair_id,)).fetchone()
                status, fill_cursor, verify_cursor = row
                if status == REPAIR_STATUS_COMPLETE:
                    return processed, True
                if status == REPAIR_STATUS_FILLING:
                    if fill_cursor >= unit_count:
                        db.execute('UPDATE _archive_repairs SET status=? WHERE repair_id=?',
                                   (REPAIR_STATUS_VERIFYING, repair_id))
                        status = REPAIR_STATUS_VERIFYING
                    else:
                        seq = fill_cursor
                        expected = db.execute(
                            'SELECT key, length, digest FROM _archive_blocks '
                            'WHERE backup_id=? AND store_name=? AND seq=?',
                            (backup_id, store_name, seq)).fetchone()
                        source_meta = [db.execute(
                            'SELECT key, length FROM _archive_blocks '
                            'WHERE backup_id=? AND store_name=? AND seq=?',
                            (backup_id, name, seq)).fetchone() for name in other_names]
            if status == REPAIR_STATUS_FILLING:
                key, wanted_len, wanted_digest = expected
                reads = []
                for index, source in enumerate(sources):
                    source_key, _source_len = source_meta[index]
                    data = source.get(backup_id, source_key)
                    processed += len(data)
                    reads.append(data)
                # XOR over the full stripe width, then trim to the replaced
                # disk's own stored length: a full target can be rebuilt even
                # when one of its two sources is a shorter (tail) block.
                rebuilt = _xor_bytes(reads[0], reads[1], block)[:wanted_len]
                if len(rebuilt) != wanted_len or hashlib.sha256(rebuilt).hexdigest() != wanted_digest:
                    raise ValueError('repaired block %d of %r failed verification'
                                     % (seq, backup_id))
                target.put(backup_id, key, rebuilt)
                processed += len(rebuilt)
                with self._index(write=True) as db:
                    db.execute('UPDATE _archive_repairs SET fill_cursor=? WHERE repair_id=?',
                               (seq + 1, repair_id))
                continue

            # Verifying phase: read the replaced disk back and compare against
            # the index.  A single bad block sends the job back through fill.
            with self._index(write=True) as db:
                if verify_cursor >= unit_count:
                    db.execute('UPDATE _archive_repairs SET status=? WHERE repair_id=?',
                               (REPAIR_STATUS_COMPLETE, repair_id))
                    return processed, True
                seq = verify_cursor
                key, wanted_len, wanted_digest = db.execute(
                    'SELECT key, length, digest FROM _archive_blocks '
                    'WHERE backup_id=? AND store_name=? AND seq=?',
                    (backup_id, store_name, seq)).fetchone()
            try:
                data = target.get(backup_id, key)
            except KeyError:
                data = None
            else:
                processed += len(data)
            good = data is not None and len(data) == wanted_len \
                and hashlib.sha256(data).hexdigest() == wanted_digest
            with self._index(write=True) as db:
                if good:
                    db.execute('UPDATE _archive_repairs SET verify_cursor=? WHERE repair_id=?',
                               (seq + 1, repair_id))
                else:
                    db.execute(
                        'UPDATE _archive_repairs SET status=?, fill_cursor=?, verify_cursor=0 '
                        'WHERE repair_id=?',
                        (REPAIR_STATUS_FILLING, seq, repair_id))

        with self._index() as db:
            final_status = db.execute(
                'SELECT status FROM _archive_repairs WHERE repair_id=?',
                (repair_id,)).fetchone()[0]
        return processed, final_status == REPAIR_STATUS_COMPLETE
