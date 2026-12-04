"""Capture and atomically install one tenant's deployment configuration graph."""
import hashlib
import json
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass


class Conflict(ValueError):
    pass


@dataclass(frozen=True)
class Snapshot:
    tenant: str
    services: tuple
    routes: tuple

    @property
    def digest(self):
        data = json.dumps((self.tenant, self.services, self.routes), separators=(',', ':'), ensure_ascii=True)
        return hashlib.sha256(data.encode('ascii')).hexdigest()


class Catalog:
    def __init__(self, path):
        self.path = path
        with self._db(write=True) as db:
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
