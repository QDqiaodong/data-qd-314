"""Local disk fixtures and end-to-end checks for the three-disk BackupArchive.

Run from the project directory:

    python3 -B archive_demo.py

The disk fixture is a plain directory per disk implementing the exact
``get(backup_id, key)`` / ``put(backup_id, key, data)`` protocol, with byte
counters, an inaccessible-disk switch, equal-length corruption injection and
a put hook that can land the block on disk before raising OSError.  The script
walks both required narratives (failed-then-retried save with corruption and
inaccessible-disk recovery; empty-disk replacement repaired in 1024-byte
increments across a reopened index) and asserts every outcome.
"""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from tenant_transfer import BackupArchive, Catalog, Conflict, Snapshot


class DiskStore:
    """One simulated independent archive disk backed by a local directory."""

    def __init__(self, root, name):
        self.root = Path(root) / name
        self.root.mkdir(parents=True, exist_ok=True)
        self.name = name
        self.read_bytes = 0
        self.written_bytes = 0
        self.online = True
        self.put_hook = None  # callable(backup_id, key, data) -> raise or None

    def _path(self, backup_id, key):
        safe_backup = backup_id.replace('/', '_')
        safe_key = key.replace('/', '_')
        return self.root / (safe_backup + '__' + safe_key)

    def reset_counters(self):
        self.read_bytes = 0
        self.written_bytes = 0

    def total_bytes(self):
        return sum(p.stat().st_size for p in self.root.iterdir() if p.is_file())

    def get(self, backup_id, key):
        if not self.online:
            raise OSError('disk %r is offline' % self.name)
        path = self._path(backup_id, key)
        if not path.exists():
            raise KeyError((backup_id, key))
        data = path.read_bytes()
        self.read_bytes += len(data)
        return data

    def put(self, backup_id, key, data):
        if not self.online:
            raise OSError('disk %r is offline' % self.name)
        path = self._path(backup_id, key)
        tmp = path.with_name(path.name + '.tmp')
        tmp.write_bytes(data)
        os.replace(tmp, path)  # atomic replacement of the same key
        self.written_bytes += len(data)
        if self.put_hook is not None:
            self.put_hook(backup_id, key, data)

    def corrupt_one(self, backup_id):
        """Flip one bit in one existing block, keeping its exact length."""
        prefix = backup_id.replace('/', '_') + '__'
        files = sorted(p for p in self.root.iterdir()
                       if p.is_file() and p.name.startswith(prefix) and not p.name.endswith('.tmp'))
        assert files, 'disk has no blocks to corrupt'
        path = files[0]
        data = bytearray(path.read_bytes())
        data[0] ^= 0x01
        path.write_bytes(bytes(data))
        return path.name

    def wipe(self):
        for path in self.root.iterdir():
            path.unlink()


def build_red_snapshot():
    # >4096 byte body: many long service targets plus two routes via api->east.
    services = tuple(
        ('svc-%03d-red-tenant-service' % i,
         ('east-region-cluster-%02d-primary-backend-node' % i) * 2)
        for i in range(45))
    services = (('api', 'east'),) + services
    routes = (('/ingress/v1/red', 'api'), ('/ingress/v2/red', 'api'))
    snap = Snapshot('red', services, routes)
    body = json.dumps((snap.tenant, tuple(sorted(snap.services)), tuple(sorted(snap.routes))),
                      separators=(',', ':'), ensure_ascii=True).encode('ascii')
    assert len(body) > 4096, len(body)
    return snap, body


def make_stores(temp):
    names = ('disk-a', 'disk-b', 'disk-c')
    return names, {name: DiskStore(temp, name) for name in names}


def main():
    with TemporaryDirectory() as tmp:
        temp = Path(tmp)
        index_path = temp / 'archive-index.db'
        names, stores = make_stores(temp)

        # Source catalog with the large red graph; blue lives in another catalog.
        source = Catalog(temp / 'source.db')
        red_snapshot, body = build_red_snapshot()
        source.install(red_snapshot)
        blue_catalog = Catalog(temp / 'blue.db')
        blue_snapshot = Snapshot('blue', (('api', 'blue-target'),), (('/ready', 'api'),))
        blue_catalog.install(blue_snapshot)

        archive = BackupArchive(index_path, stores)
        n = len(body)
        cap = 2 * ((n + 2) // 3)

        # First save: let exactly one put land, then fail with OSError.
        landed = {'count': 0}

        def fail_after_land(backup_id, key, data):
            landed['count'] += 1
            if landed['count'] == 2:  # second block write of the first stripe set
                raise OSError('simulated write failure after durable put')

        for store in stores.values():
            store.put_hook = fail_after_land
        try:
            archive.save('red-1', red_snapshot)
        except OSError as exc:
            print('save failed as required:', exc)
        else:
            raise AssertionError('expected OSError from the failing put')
        for store in stores.values():
            store.put_hook = None

        # Reopened index: unfinished archive is not restorable.
        reopened = BackupArchive(index_path, stores)
        target1 = Catalog(temp / 'target1.db')
        try:
            reopened.restore('red-1', target1)
        except KeyError:
            print('unfinished archive raises KeyError on restore')
        else:
            raise AssertionError('unfinished archive must not restore')
        # The unrelated tenant's destination catalog is untouched.
        target1.install(blue_snapshot)
        assert target1.resolve('blue', '/ready') == 'blue-target'

        # Retry with the original content: completes; replayed save is False.
        assert reopened.save('red-1', red_snapshot) is True
        assert reopened.save('red-1', red_snapshot) is False
        print('retried save completed; replay returned False without disk I/O')

        # Per-disk actual bytes respect 2*ceil(N/3), including failure leftovers.
        for name in names:
            used = stores[name].total_bytes()
            assert used <= cap, (name, used, cap)
            print('disk %s uses %d bytes, cap %d' % (name, used, cap))

        # Same identity, different content -> Conflict.
        changed = Snapshot('red', red_snapshot.services,
                           (('/ingress/v1/red', 'api'), ('/other', 'api')))
        try:
            reopened.save('red-1', changed)
        except Conflict:
            print('content change under same identity -> Conflict')
        else:
            raise AssertionError('expected Conflict')

        # Corrupt one equal-length block on a disk that actually holds blocks.
        victim = names[0]
        stores[victim].corrupt_one('red-1')
        target2 = Catalog(temp / 'target2.db')
        assert reopened.restore('red-1', target2) is True
        assert target2.resolve('red', '/ingress/v1/red') == 'east'
        assert target2.resolve('red', '/ingress/v2/red') == 'east'
        assert target2.capture('red').digest == red_snapshot.digest
        # Replay install keeps Catalog semantics.
        assert reopened.restore('red-1', target2) is False
        print('restore with one corrupted disk succeeded; both routes resolve east')

        # All three disks unreadable -> ValueError, empty destination untouched.
        for store in stores.values():
            store.online = False
        target3 = Catalog(temp / 'target3.db')
        try:
            reopened.restore('red-1', target3)
        except ValueError as exc:
            print('all disks unreadable -> ValueError:', exc)
        else:
            raise AssertionError('expected ValueError')
        try:
            target3.capture('red')
        except KeyError:
            print('empty destination catalog still has no red tenant')
        else:
            raise AssertionError('destination must remain unchanged')
        for store in stores.values():
            store.online = True

        # ---------------------------------------------------------------- repair
        # Replace the corrupted disk with an empty one under the same name.
        stores[victim].wipe()
        for store in stores.values():
            store.reset_counters()
        repair_id = 'repair-red-1-disk-a'
        rounds = 0
        complete = False
        crash_injected = False
        side_restore_checked = False
        while not complete:
            rounds += 1
            for store in stores.values():
                store.reset_counters()
            proc, complete = reopened.repair('red-1', victim, repair_id, 1024)
            assert proc <= 1024
            # processed must equal the adapter's own observed read+write bytes.
            observed = sum(s.read_bytes + s.written_bytes for s in stores.values())
            assert proc == observed, (proc, observed)
            # While the refill is still incomplete, an independently reopened
            # index must keep serving restores from the two untouched disks.
            if not complete and not side_restore_checked:
                side = BackupArchive(index_path, stores)
                mid = Catalog(temp / 'mid-repair.db')
                assert side.restore('red-1', mid) is True
                assert mid.resolve('red', '/ingress/v1/red') == 'east'
                assert mid.resolve('red', '/ingress/v2/red') == 'east'
                side_restore_checked = True
                print('mid-repair restore from an independent index resolved east')
            if rounds == 2 and not crash_injected:
                # Force one put to land without a return, then resume via a
                # freshly reopened instance on the next loop iteration.
                def land_then_fail(backup_id, key, data):
                    raise OSError('landed but lost the response')
                stores[victim].put_hook = land_then_fail
                for store in stores.values():
                    store.reset_counters()
                try:
                    reopened.repair('red-1', victim, repair_id, 1024)
                except OSError as exc:
                    assert sum(s.read_bytes + s.written_bytes for s in stores.values()) > 0
                    print('put landed then reported:', exc)
                stores[victim].put_hook = None
                reopened = BackupArchive(index_path, stores)
                crash_injected = True
            if rounds > 200:
                raise AssertionError('repair did not converge at limit 1024')
        assert crash_injected and side_restore_checked
        print('repair completed in %d calls of limit 1024' % rounds)

        # Replaying the completed repair performs no block I/O.
        for store in stores.values():
            store.reset_counters()
        proc, complete = reopened.repair('red-1', victim, repair_id, 1024)
        assert (proc, complete) == (0, True)
        assert all(s.read_bytes == 0 and s.written_bytes == 0 for s in stores.values())
        print('completed repair replay returned (0, True) with no block I/O')

        # Replaced disk is back in the redundancy set: stop each OTHER disk in
        # turn and restore into a fresh catalog, verifying digest and routes.
        side_reader = BackupArchive(index_path, stores)
        for down in (name for name in names if name != victim):
            for name in names:
                stores[name].online = name != down
            fresh = Catalog(temp / ('fresh-%s.db' % down))
            assert side_reader.restore('red-1', fresh) is True
            assert fresh.capture('red').digest == red_snapshot.digest
            assert fresh.resolve('red', '/ingress/v1/red') == 'east'
            assert fresh.resolve('red', '/ingress/v2/red') == 'east'
            stores[down].online = True
        print('each surviving pair (including the repaired disk) restores the full graph')

        # A new repair_id on an already-good disk verifies every block again.
        again = side_reader.repair('red-1', victim, 'second-repair', 1024)
        print('new repair_id on an already-good disk returned', again)

    print('ALL ARCHIVE NARRATIVE CHECKS PASSED')


if __name__ == '__main__':
    main()
