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
