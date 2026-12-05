"""Persistent SQLite backend adapter for BackendPool verification.

This is the standalone local fixture described by the task: its state is
committed in its own SQLite file, outside the Catalog, and every method is
usable from independent processes.  It implements exactly the gate protocol
that :class:`tenant_transfer.BackendPool` relies on:

``available() / usage(target) / holdings() / take(...) / drop(...) / close(...)``

The optional pause hooks make a subprocess block *inside* ``take`` after the
quota write has committed and the connection closed but before ``take``
returns.  That is the explicit synchronization point used to reproduce the
"executor exits after the backend deducted quota but before the caller was
told" window without relying on timing.
"""
import sqlite3
from contextlib import closing

from tenant_transfer import BackendPool, Catalog


class SqliteGate:
    def __init__(self, path, backends=None, *, pause_target=None,
                 ready_event=None, resume_event=None, pause_timeout=60):
        self.path = str(path)
        self.pause_target = pause_target
        self.ready_event = ready_event
        self.resume_event = resume_event
        self.pause_timeout = pause_timeout
        if backends:
            self.seed(backends)

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.execute('PRAGMA busy_timeout=10000')
        return db

    def seed(self, backends):
        """Create the backend table and seed ``{name: capacity}``."""
        with closing(self._connect()) as db, db:
            db.execute(
                'CREATE TABLE IF NOT EXISTS backends ('
                'name TEXT PRIMARY KEY, capacity INTEGER NOT NULL, '
                'closed INTEGER NOT NULL DEFAULT 0)')
            db.execute(
                'CREATE TABLE IF NOT EXISTS holdings ('
                'token TEXT NOT NULL, slot INTEGER NOT NULL, target TEXT NOT NULL, '
                'PRIMARY KEY (token, slot))')
            for name, capacity in backends.items():
                db.execute(
                    'INSERT OR IGNORE INTO backends(name, capacity, closed) '
                    'VALUES (?, ?, 0)', (name, int(capacity)))

    # ------------------------------------------------------------- queries
    def available(self):
        """Open backends mapped to currently free quota; full ones keep 0."""
        with closing(self._connect()) as db:
            rows = db.execute(
                'SELECT b.name, b.capacity - COALESCE(h.used, 0) AS free '
                'FROM backends b LEFT JOIN ('
                'SELECT target, COUNT(*) AS used FROM holdings GROUP BY target'
                ') h ON h.target = b.name '
                'WHERE b.closed = 0 ORDER BY b.name').fetchall()
        return {name: int(free) for name, free in rows}

    def usage(self, target):
        """Actual committed occupancy count; queryable after close."""
        with closing(self._connect()) as db:
            row = db.execute('SELECT COUNT(*) FROM holdings WHERE target=?',
                              (target,)).fetchone()
        return int(row[0])

    def holdings(self):
        """Current actual occupancy as a set of ``(token, slot, target)``."""
        with closing(self._connect()) as db:
            rows = db.execute('SELECT token, slot, target FROM holdings').fetchall()
        return {(token, int(slot), target) for token, slot, target in rows}

    # ------------------------------------------------------------- mutations
    def take(self, token, slot, target):
        """Atomically claim one quota.

        Same ``(token, slot, target)`` is idempotent success; a slot already
        bound to another backend returns ``False``; closed/full/unknown
        targets refuse a new claim.
        """
        db = self._connect()
        took = False
        try:
            db.execute('BEGIN IMMEDIATE')
            backend = db.execute(
                'SELECT capacity, closed FROM backends WHERE name=?',
                (target,)).fetchone()
            if backend is None:
                db.rollback()
                return False
            capacity, closed = backend
            if closed:
                db.rollback()
                return False
            existing = db.execute(
                'SELECT target FROM holdings WHERE token=? AND slot=?',
                (token, slot)).fetchone()
            if existing is not None:
                if existing[0] == target:
                    db.commit()
                    took = True
                else:
                    db.rollback()
                    return False
            else:
                used = db.execute(
                    'SELECT COUNT(*) FROM holdings WHERE target=?',
                    (target,)).fetchone()[0]
                if used >= capacity:
                    db.rollback()
                    return False
                db.execute(
                    'INSERT INTO holdings(token, slot, target) VALUES (?, ?, ?)',
                    (token, slot, target))
                db.commit()
                took = True
        finally:
            db.close()

        # Explicit sync point: the claim is durably committed and the write
        # connection is closed before the process blocks here.
        if took and self.pause_target is not None and target == self.pause_target:
            if self.ready_event is not None:
                self.ready_event.set()
            if self.resume_event is not None and not self.resume_event.wait(
                    self.pause_timeout):
                raise RuntimeError('timed out waiting for the resume sync point')
        return took

    def drop(self, token, slot, target):
        """Release the matching occupancy; missing triples are no-ops."""
        with closing(self._connect()) as db, db:
            db.execute(
                'DELETE FROM holdings WHERE token=? AND slot=? AND target=?',
                (token, slot, target))

    def close(self, target):
        """Forbid new takes on a backend; repeatable."""
        with closing(self._connect()) as db, db:
            db.execute('UPDATE backends SET closed=1 WHERE name=?', (target,))


def paused_admit_worker(catalog_path, gate_path, tenant, request_id, groups,
                        pause_target, ready_event, resume_event, queue):
    """Spawn target: run one real admit in a fresh process with a paused take.

    The gate pauses after committing the ``pause_target`` claim.  The final
    admit result (or a serialized error) is posted to ``queue``.
    """
    try:
        catalog = Catalog(catalog_path)
        gate = SqliteGate(
            gate_path, pause_target=pause_target,
            ready_event=ready_event, resume_event=resume_event)
        pool = BackendPool(catalog, gate)
        result = pool.admit(tenant, request_id, groups)
        queue.put(('admit', result))
    except BaseException as exc:  # report across the process boundary
        queue.put(('error', '%s: %s' % (type(exc).__name__, exc)))
        raise
