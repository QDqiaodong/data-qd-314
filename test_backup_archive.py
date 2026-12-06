"""Rule tests for the three-disk erasure-coded BackupArchive.

The disk fixture is an in-memory map implementing the documented
``get/put`` protocol with byte counters, offline switches, equal-length
corruption and put hooks that can fail after a durable write.  A separate
directory-backed fixture is exercised end to end in ``archive_demo.py``.
"""
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from tenant_transfer import (
    ARCHIVE_MAX_BACKUPS,
    ARCHIVE_MAX_REPAIRS,
    REPAIR_MAX_LIMIT,
    REPAIR_MIN_LIMIT,
    BackupArchive,
    Catalog,
    Conflict,
    Snapshot,
)


class MemoryStore:
    def __init__(self, name):
        self.name = name
        self.data = {}
        self.read_bytes = 0
        self.written_bytes = 0
        self.online = True
        self.put_hook = None

    def reset_counters(self):
        self.read_bytes = 0
        self.written_bytes = 0

    def get(self, backup_id, key):
        if not self.online:
            raise OSError('disk %s offline' % self.name)
        if (backup_id, key) not in self.data:
            raise KeyError((backup_id, key))
        data = self.data[(backup_id, key)]
        self.read_bytes += len(data)
        return data

    def put(self, backup_id, key, data):
        if not self.online:
            raise OSError('disk %s offline' % self.name)
        self.data[(backup_id, key)] = bytes(data)
        self.written_bytes += len(data)
        if self.put_hook is not None:
            self.put_hook(backup_id, key, data)

    def corrupt(self, backup_id, seq):
        key = 'blk-%06d' % seq
        raw = bytearray(self.data[(backup_id, key)])
        raw[0] ^= 0x01
        self.data[(backup_id, key)] = bytes(raw)

    def wipe(self):
        self.data.clear()

    def used_bytes(self, backup_id):
        return sum(len(v) for (bid, _key), v in self.data.items() if bid == backup_id)


def make_stores(names=('disk-a', 'disk-b', 'disk-c')):
    return {name: MemoryStore(name) for name in names}


def snapshot(tenant='red', *, services=None, routes=None):
    if services is None:
        services = (('api', 'east'), ('web', 'west-target'))
    if routes is None:
        routes = (('/a', 'api'), ('/b', 'api'))
    return Snapshot(tenant, services, routes)


def large_snapshot():
    services = (('api', 'east'),) + tuple(
        ('svc-%03d-service' % i, ('east-cluster-%02d-backend-node' % i) * 2)
        for i in range(45))
    return Snapshot('red', services, (('/one', 'api'), ('/two', 'api')))


class BackupArchiveConstructionTests(unittest.TestCase):
    def test_requires_exactly_three_stores_with_get_and_put(self):
        with TemporaryDirectory() as temp:
            index = Path(temp) / 'index.db'
            with self.assertRaises(ValueError):
                BackupArchive(index, {})
            with self.assertRaises(ValueError):
                BackupArchive(index, {'a': object()})
            two = make_stores(('a', 'b'))
            with self.assertRaises(ValueError):
                BackupArchive(index, two)
            four = make_stores(('a', 'b', 'c', 'd'))
            with self.assertRaises(ValueError):
                BackupArchive(index, four)
            bad = make_stores()
            bad['disk-a'] = object()
            with self.assertRaises(ValueError):
                BackupArchive(index, bad)

    def test_store_names_must_be_valid_text(self):
        with TemporaryDirectory() as temp:
            stores = make_stores()
            stores[''] = stores.pop('disk-a')
            with self.assertRaises(ValueError):
                BackupArchive(Path(temp) / 'i.db', stores)


class BackupArchiveSaveTests(unittest.TestCase):
    def setUp(self):
        self._dir = TemporaryDirectory()
        self.temp = Path(self._dir.name)
        self.stores = make_stores()
        self.index = self.temp / 'index.db'
        self.archive = BackupArchive(self.index, self.stores)

    def tearDown(self):
        self._dir.cleanup()

    def test_first_save_true_replay_false_without_disk_io(self):
        snap = snapshot()
        self.assertTrue(self.archive.save('b1', snap))
        for store in self.stores.values():
            store.reset_counters()
        self.assertFalse(self.archive.save('b1', snap))
        self.assertTrue(all(s.read_bytes == 0 and s.written_bytes == 0
                            for s in self.stores.values()))

    def test_same_identity_different_content_conflicts(self):
        self.archive.save('b1', snapshot())
        with self.assertRaises(Conflict):
            self.archive.save('b1', snapshot(routes=(('/a', 'api'), ('/c', 'api'))))

    def test_capacity_bound_on_every_disk_including_retry_leftovers(self):
        snap = large_snapshot()
        import json as _json
        canon = _json.dumps((snap.tenant, tuple(sorted(snap.services)),
                             tuple(sorted(snap.routes))),
                            separators=(',', ':'), ensure_ascii=True).encode('ascii')
        n = len(canon)
        cap = 2 * ((n + 2) // 3)

        attempts = {'count': 0}

        def fail_once(bid, key, data):
            attempts['count'] += 1
            if attempts['count'] == 2:
                raise OSError('landed then failed')

        for store in self.stores.values():
            store.put_hook = fail_once
        with self.assertRaises(OSError):
            self.archive.save('big', snap)
        for store in self.stores.values():
            store.put_hook = None
        # Leftover blocks already count against the disk capacity.
        for name, store in self.stores.items():
            self.assertLessEqual(store.used_bytes('big'), cap)
        self.assertTrue(self.archive.save('big', snap))
        for name, store in self.stores.items():
            self.assertLessEqual(store.used_bytes('big'), cap, name)

    def test_unfinished_save_is_keyerror_but_retry_completes(self):
        snap = large_snapshot()

        def always_fail(bid, key, data):
            raise OSError('nope')

        for store in self.stores.values():
            store.put_hook = always_fail
        with self.assertRaises(OSError):
            self.archive.save('b2', snap)
        for store in self.stores.values():
            store.put_hook = None
        with self.assertRaises(KeyError):
            self.archive.restore('b2', Catalog(self.temp / 'dest.db'))
        # Reopened index keeps the identity and resumes on the same content.
        reopened = BackupArchive(self.index, self.stores)
        self.assertTrue(reopened.save('b2', snap))

    def test_invalid_snapshot_shapes_raise_value_error(self):
        bad_shapes = [
            Snapshot('red', (('api', 'east'),), (('/x', 'ghost'),)),       # dangling route
            Snapshot('red', (('', 'east'),), ()),                          # empty key
            Snapshot('red', (('api', 'x' * 257),), ()),                    # overlong value
            Snapshot('red', (('api', 'east'), ('api', 'west')), ()),       # duplicate service
        ]
        for bad in bad_shapes:
            with self.assertRaises(ValueError):
                self.archive.save('bad', bad)

    def test_graph_size_cap_enforced(self):
        services = tuple(('svc-%03d' % i, 'target-%03d' % i) for i in range(129))
        with self.assertRaises(ValueError):
            self.archive.save('oversized', Snapshot('red', services, ()))

    def test_backup_identity_capacity(self):
        snap = snapshot()
        for i in range(ARCHIVE_MAX_BACKUPS):
            self.assertTrue(self.archive.save('b%02d' % i, snap))
        with self.assertRaises(Conflict):
            self.archive.save('one-too-many', snap)
        # Already registered identities remain usable.
        self.assertFalse(self.archive.save('b00', snap))

    def test_identity_text_validation(self):
        with self.assertRaises(ValueError):
            self.archive.save('', snapshot())
        with self.assertRaises(ValueError):
            self.archive.save('x' * 257, snapshot())


class BackupArchiveRestoreTests(unittest.TestCase):
    def setUp(self):
        self._dir = TemporaryDirectory()
        self.temp = Path(self._dir.name)
        self.stores = make_stores()
        self.index = self.temp / 'index.db'
        self.archive = BackupArchive(self.index, self.stores)
        self.snap = large_snapshot()
        self.archive.save('red-1', self.snap)

    def tearDown(self):
        self._dir.cleanup()

    def test_unknown_and_unfinished_identities_are_keyerror(self):
        with self.assertRaises(KeyError):
            self.archive.restore('missing', Catalog(self.temp / 'd.db'))

    def test_clean_restore_installs_and_replays(self):
        catalog = Catalog(self.temp / 'dest.db')
        self.assertTrue(self.archive.restore('red-1', catalog))
        self.assertEqual(catalog.capture('red').digest, self.snap.digest)
        # Catalog's own same-content replay semantics are preserved.
        self.assertFalse(self.archive.restore('red-1', catalog))

    def test_corrupted_equal_length_block_on_one_disk_is_rebuilt(self):
        victim = 'disk-b'
        self.stores[victim].corrupt('red-1', 0)
        catalog = Catalog(self.temp / 'dest.db')
        self.assertTrue(self.archive.restore('red-1', catalog))
        self.assertEqual(catalog.resolve('red', '/one'), 'east')
        self.assertEqual(catalog.resolve('red', '/two'), 'east')
        self.assertEqual(catalog.capture('red').digest, self.snap.digest)

    def test_offline_disk_is_tolerated(self):
        self.stores['disk-c'].online = False
        catalog = Catalog(self.temp / 'dest.db')
        self.assertTrue(self.archive.restore('red-1', catalog))
        self.assertEqual(catalog.capture('red').digest, self.snap.digest)

    def test_missing_blocks_on_one_disk_are_tolerated(self):
        for (bid, key) in list(self.stores['disk-a'].data):
            if bid == 'red-1':
                del self.stores['disk-a'].data[(bid, key)]
        catalog = Catalog(self.temp / 'dest.db')
        self.assertTrue(self.archive.restore('red-1', catalog))

    def test_two_failed_disks_raise_valueerror_and_leave_dest_untouched(self):
        self.stores['disk-a'].online = False
        self.stores['disk-b'].online = False
        catalog = Catalog(self.temp / 'empty.db')
        with self.assertRaises(ValueError):
            self.archive.restore('red-1', catalog)
        with self.assertRaises(KeyError):
            catalog.capture('red')

    def test_corruption_on_two_disks_same_position_rejected(self):
        self.stores['disk-a'].corrupt('red-1', 1)
        self.stores['disk-b'].corrupt('red-1', 1)
        with self.assertRaises(ValueError):
            self.archive.restore('red-1', Catalog(self.temp / 'd.db'))

    def test_length_is_not_accepted_as_proof_of_integrity(self):
        # Correct length, wrong content, on every block of one disk.
        with self.archive._index() as db:
            unit_count = db.execute(
                'SELECT unit_count FROM _archive_backups WHERE backup_id=?',
                ('red-1',)).fetchone()[0]
        for seq in range(unit_count):
            self.stores['disk-c'].corrupt('red-1', seq)
        catalog = Catalog(self.temp / 'dest.db')
        self.assertTrue(self.archive.restore('red-1', catalog))
        self.assertEqual(catalog.capture('red').digest, self.snap.digest)

    def test_reopened_index_restores(self):
        reopened = BackupArchive(self.index, self.stores)
        catalog = Catalog(self.temp / 'dest.db')
        self.assertTrue(reopened.restore('red-1', catalog))


class BackupArchiveRepairTests(unittest.TestCase):
    def setUp(self):
        self._dir = TemporaryDirectory()
        self.temp = Path(self._dir.name)
        self.stores = make_stores()
        self.index = self.temp / 'index.db'
        self.archive = BackupArchive(self.index, self.stores)
        self.snap = large_snapshot()
        self.archive.save('red-1', self.snap)
        self.victim = 'disk-a'

    def tearDown(self):
        self._dir.cleanup()

    def test_limit_validation_rejects_booleans_and_out_of_range(self):
        for bad in (REPAIR_MIN_LIMIT - 1, REPAIR_MAX_LIMIT + 1, True, False, 1024.0, '1024'):
            with self.assertRaises(ValueError):
                self.archive.repair('red-1', self.victim, 'r1', bad)

    def test_unknown_backup_or_disk_is_keyerror(self):
        with self.assertRaises(KeyError):
            self.archive.repair('ghost', self.victim, 'r1', 1024)
        with self.assertRaises(KeyError):
            self.archive.repair('red-1', 'disk-x', 'r1', 1024)

    def test_repair_refills_empty_disk_and_converges_at_minimum_limit(self):
        self.stores[self.victim].wipe()
        complete = False
        rounds = 0
        total = 0
        while not complete:
            rounds += 1
            processed, complete = self.archive.repair(
                'red-1', self.victim, 'r1', REPAIR_MIN_LIMIT)
            self.assertLessEqual(processed, REPAIR_MIN_LIMIT)
            total += processed
            self.assertLess(rounds, 100)
        self.assertTrue(complete)
        # The repaired disk now verifies against the index on its own.
        reopened = BackupArchive(self.index, self.stores)
        for down in ('disk-b', 'disk-c'):
            for name in self.stores:
                self.stores[name].online = name != down
            catalog = Catalog(self.temp / ('dest-%s.db' % down))
            self.assertTrue(reopened.restore('red-1', catalog))
            self.assertEqual(catalog.capture('red').digest, self.snap.digest)
            self.stores[down].online = True

    def test_processed_matches_adapter_bytes_and_replay_is_zero_io(self):
        self.stores[self.victim].wipe()
        observed = 0
        complete = False
        while not complete:
            for store in self.stores.values():
                store.reset_counters()
            processed, complete = self.archive.repair(
                'red-1', self.victim, 'r2', 2048)
            observed_now = sum(s.read_bytes + s.written_bytes for s in self.stores.values())
            self.assertEqual(processed, observed_now)
            observed += processed
        self.assertGreater(observed, 0)
        for store in self.stores.values():
            store.reset_counters()
        processed, complete = self.archive.repair('red-1', self.victim, 'r2', 2048)
        self.assertEqual((processed, complete), (0, True))
        self.assertEqual(sum(s.read_bytes + s.written_bytes for s in self.stores.values()), 0)

    def test_put_that_landed_without_return_resumes_after_reopen(self):
        self.stores[self.victim].wipe()

        def land_then_fail(bid, key, data):
            if key == 'blk-000000':
                raise OSError('lost response after durable write')

        self.stores[self.victim].put_hook = land_then_fail
        with self.assertRaises(OSError):
            self.archive.repair('red-1', self.victim, 'r3', 1024)
        self.stores[self.victim].put_hook = None
        # A brand-new instance resumes the same repair identity.
        reopened = BackupArchive(self.index, self.stores)
        complete = False
        rounds = 0
        while not complete:
            _p, complete = reopened.repair('red-1', self.victim, 'r3', 1024)
            rounds += 1
            self.assertLess(rounds, 100)
        catalog = Catalog(self.temp / 'dest.db')
        self.assertTrue(reopened.restore('red-1', catalog))

    def test_landed_failure_after_several_puts_still_converges(self):
        self.stores[self.victim].wipe()
        # Each minimum-limit call fills one block; drive three down first.
        for _ in range(3):
            self.archive.repair('red-1', self.victim, 'r-late', 1024)

        def fail_on_next_put(bid, key, data):
            raise OSError('put landed without a response')

        self.stores[self.victim].put_hook = fail_on_next_put
        with self.assertRaises(OSError):
            self.archive.repair('red-1', self.victim, 'r-late', 1024)
        self.stores[self.victim].put_hook = None
        complete = False
        while not complete:
            _p, complete = self.archive.repair('red-1', self.victim, 'r-late', 1024)
        catalog = Catalog(self.temp / 'late.db')
        self.assertTrue(self.archive.restore('red-1', catalog))
        self.assertEqual(catalog.capture('red').digest, self.snap.digest)

    def test_repair_identity_parameter_conflicts(self):
        self.stores[self.victim].wipe()
        self.archive.repair('red-1', self.victim, 'rid', 1024)
        # Same repair id, different disk or backup -> Conflict.
        with self.assertRaises(Conflict):
            self.archive.repair('red-1', 'disk-b', 'rid', 1024)
        # A second concurrent repair identity on the same backup -> Conflict.
        with self.assertRaises(Conflict):
            self.archive.repair('red-1', self.victim, 'other-rid', 1024)

    def test_repair_identity_capacity(self):
        # Complete repairs still consume distinct identities up to the cap.
        for i in range(ARCHIVE_MAX_REPAIRS):
            complete = False
            rounds = 0
            while not complete:
                _p, complete = self.archive.repair(
                    'red-1', self.victim, 'rid-%02d' % i, 4096)
                rounds += 1
                self.assertLess(rounds, 100)
        with self.assertRaises(Conflict):
            self.archive.repair('red-1', self.victim, 'rid-too-many', 4096)
        # A registered identity still replays.
        self.assertEqual(self.archive.repair('red-1', self.victim, 'rid-00', 4096),
                         (0, True))

    def test_repeated_replacement_needs_new_repair_id(self):
        complete = False
        while not complete:
            _p, complete = self.archive.repair('red-1', self.victim, 'first', 4096)
        # Replace the disk a second time; the old identity just replays.
        self.stores[self.victim].wipe()
        self.assertEqual(self.archive.repair('red-1', self.victim, 'first', 4096),
                         (0, True))
        complete = False
        while not complete:
            _p, complete = self.archive.repair('red-1', self.victim, 'second', 4096)
        self.assertTrue(complete)

    def test_repair_does_not_write_the_two_unchanged_disks(self):
        self.stores[self.victim].wipe()
        before = {name: dict(self.stores[name].data)
                  for name in self.stores if name != self.victim}
        complete = False
        while not complete:
            _p, complete = self.archive.repair('red-1', self.victim, 'r4', 1024)
        for name in before:
            self.assertEqual(self.stores[name].data, before[name])


class BackupArchiveRoleAndRepairEdgeTests(unittest.TestCase):
    def test_role_order_does_not_depend_on_store_name_sorting(self):
        with TemporaryDirectory() as temp:
            # Deliberately non-alphabetical names; data0 must stay bound to zeta.
            stores = make_stores(('zeta', 'mid', 'alpha'))
            archive = BackupArchive(Path(temp) / 'i.db', stores)
            snap = large_snapshot()
            self.assertTrue(archive.save('b1', snap))
            stores['zeta'].corrupt('b1', 0)
            catalog = Catalog(Path(temp) / 'dest.db')
            self.assertTrue(archive.restore('b1', catalog))
            self.assertEqual(catalog.capture('red').digest, snap.digest)

    def test_source_oserror_during_repair_propagates_and_resumes(self):
        with TemporaryDirectory() as temp:
            stores = make_stores()
            index = Path(temp) / 'i.db'
            archive = BackupArchive(index, stores)
            snap = large_snapshot()
            archive.save('b1', snap)
            stores['disk-a'].wipe()
            stores['disk-b'].online = False
            with self.assertRaises(OSError):
                archive.repair('b1', 'disk-a', 'rid', 1024)
            stores['disk-b'].online = True
            reopened = BackupArchive(index, stores)
            complete = False
            rounds = 0
            while not complete:
                _p, complete = reopened.repair('b1', 'disk-a', 'rid', 1024)
                rounds += 1
                self.assertLess(rounds, 100)
            catalog = Catalog(Path(temp) / 'dest.db')
            self.assertTrue(reopened.restore('b1', catalog))

    def test_verify_phase_detects_and_refills_a_bad_landed_block(self):
        with TemporaryDirectory() as temp:
            stores = make_stores()
            index = Path(temp) / 'i.db'
            archive = BackupArchive(index, stores)
            snap = large_snapshot()
            archive.save('b1', snap)
            stores['disk-a'].wipe()
            complete = False
            calls = 0
            while not complete and calls < 3:
                _p, complete = archive.repair('b1', 'disk-a', 'rid', 1024)
                calls += 1
            self.assertFalse(complete)
            # Corrupt every block the refill landed so verify must re-drive fill.
            for (bid, key) in list(stores['disk-a'].data):
                if bid == 'b1':
                    raw = bytearray(stores['disk-a'].data[(bid, key)])
                    raw[-1] ^= 0x80
                    stores['disk-a'].data[(bid, key)] = bytes(raw)
            while not complete:
                _p, complete = archive.repair('b1', 'disk-a', 'rid', 1024)
                calls += 1
                self.assertLess(calls, 100)
            catalog = Catalog(Path(temp) / 'dest.db')
            self.assertTrue(archive.restore('b1', catalog))
            self.assertEqual(catalog.capture('red').digest, snap.digest)

    def test_limit_can_change_between_resumed_calls(self):
        with TemporaryDirectory() as temp:
            stores = make_stores()
            index = Path(temp) / 'i.db'
            archive = BackupArchive(index, stores)
            archive.save('b1', large_snapshot())
            stores['disk-a'].wipe()
            complete = False
            limits = [1024, 2048, 16384, 1024, 4096]
            while not complete:
                limit = limits.pop(0) if limits else 1024
                processed, complete = archive.repair('b1', 'disk-a', 'rid', limit)
                self.assertLessEqual(processed, limit)
            self.assertTrue(complete)


class BackupArchiveSmallBodyTests(unittest.TestCase):
    def test_tiny_bodies_and_empty_tail_blocks_round_trip(self):
        with TemporaryDirectory() as temp:
            stores = make_stores()
            archive = BackupArchive(Path(temp) / 'i.db', stores)
            for size_hint in range(1, 6):
                services = (('api', 'east'),) + tuple(
                    ('s%d' % i, 't%d' % i) for i in range(size_hint))
                snap = Snapshot('red', services, (('/p', 'api'),))
                bid = 'b%d' % size_hint
                self.assertTrue(archive.save(bid, snap))
                # Every single-disk failure mode must still recover exactly.
                for victim in stores:
                    stores[victim].corrupt(bid, 0)
                    catalog = Catalog(Path(temp) / ('d-%d-%s.db' % (size_hint, victim)))
                    self.assertTrue(archive.restore(bid, catalog))
                    self.assertEqual(catalog.capture('red').digest, snap.digest)
                    stores[victim].corrupt(bid, 0)  # flip the bit back


if __name__ == '__main__':
    unittest.main(verbosity=2)
