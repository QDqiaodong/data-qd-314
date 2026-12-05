import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from tenant_transfer import (
    MAX_ADVANCE_LIMIT,
    MAX_BATCH_CHANGES,
    MAX_GRAPH_ITEMS,
    MAX_PRE_SWITCH_BATCHES,
    MAX_TEXT_LEN,
    MIN_ADVANCE_LIMIT,
    Catalog,
    Conflict,
    LiveTransfer,
    Snapshot,
)


def build_source(catalog, tenant='red'):
    """Over ten bodies: seven services and six routes, references intact."""
    services = (
        ('api', 'api-target'),
        ('old', 'old-target'),
        ('svc2', 'svc2-target'),
        ('svc3', 'svc3-target'),
        ('svc4', 'svc4-target'),
        ('svc5', 'svc5-target'),
        ('svc6', 'svc6-target'),
    )
    routes = (
        ('/live', 'api'),
        ('/old', 'old'),
        ('/api', 'api'),
        ('/r2', 'svc2'),
        ('/r3', 'svc3'),
        ('/r4', 'svc4'),
    )
    catalog.install(Snapshot(tenant, services, routes))


def drain(transfer, limit=64, max_rounds=1000):
    rounds = 0
    while rounds < max_rounds:
        result = transfer.advance(limit)
        rounds += 1
        if result['processed'] == 0:
            return result
    raise RuntimeError('advance did not converge')


# ---------------------------------------------------------------- subprocesses
def worker_advance_then_exit(source_path, target_path, tenant, limit, exit_at=1):
    """Advance until the wanted revision is ready, then exit in the callback."""
    transfer = LiveTransfer(Catalog(source_path), Catalog(target_path), tenant,
                            on_commit=lambda op, rev: (_ for _ in ()).throw(SystemExit(0))
                            if op == 'advance' and rev == exit_at else None)
    for _ in range(1000):
        transfer.advance(limit)


def worker_switch_then_exit(source_path, target_path, tenant):
    transfer = LiveTransfer(Catalog(source_path), Catalog(target_path), tenant,
                            on_commit=lambda op, rev: (_ for _ in ()).throw(SystemExit(0))
                            if op == 'switch' else None)
    answer = transfer.switch()
    # Reaching here means the callback did not exit (e.g. resume path).
    return answer


def worker_writer(source_path, target_path, tenant, expected, queue):
    transfer = LiveTransfer(Catalog(source_path), Catalog(target_path), tenant)
    transfer.begin()
    try:
        queue.put(('write', transfer.apply(expected, services=[('new', 'overlap-target')])))
    except Conflict as exc:
        queue.put(('write-conflict', str(exc)))


def worker_switcher(source_path, target_path, tenant, queue):
    transfer = LiveTransfer(Catalog(source_path), Catalog(target_path), tenant)
    transfer.begin()
    queue.put(('switch', transfer.switch()))


class StaticCatalogTests(unittest.TestCase):
    def test_transfer_preserves_scope_references_and_atomic_failure(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp)), ['red-backend', 'blue-backend', None])

    def test_conflicting_retry_keeps_previous_graph_and_content_digest(self):
        with TemporaryDirectory() as temp:
            db = Catalog(Path(temp) / 'target.db')
            graph = Snapshot('one', (('z', 'z-backend'), ('a', 'a-backend')), (('/', 'z'),))
            self.assertTrue(db.install(graph))
            self.assertFalse(db.install(db.capture('one')))
            with self.assertRaises(Conflict):
                db.install(Snapshot('one', (('z', 'new'),), (('/', 'z'),)))
            self.assertEqual(db.resolve('one', '/'), 'z-backend')


class LiveTransferNarrativeTests(unittest.TestCase):
    def test_full_live_migration_narrative(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            source_path, target_path = temp / 'source.db', temp / 'target.db'
            source, target = Catalog(source_path), Catalog(target_path)
            build_source(source)
            target.install(Snapshot('blue', (('api', 'blue-backend'),), (('/ready', 'api'),)))

            transfer = LiveTransfer(source, target, 'red')
            transfer.begin()
            # Reattaching through another instance is a no-op identity check.
            LiveTransfer(Catalog(source_path), Catalog(target_path), 'red').begin()

            # First push is strictly limited: 2 units per copied body.
            first = transfer.advance(4)
            self.assertEqual(first['processed'], 4)
            self.assertIsNone(first['ready_revision'])
            self.assertEqual(transfer.resolve('/live'), ('source', 0, 'api-target'))

            # Revision 1: create new, repoint /live, delete old service + /old,
            # update api target, all inside a single batch.
            revision = transfer.apply(
                0,
                services=[('new', 'new-target'), ('old', None), ('api', 'api-v2')],
                routes=[('/live', 'new'), ('/old', None)],
            )
            self.assertEqual(revision, 1)

            # Operator process exits inside the advance commit callback.
            import multiprocessing
            ctx = multiprocessing.get_context('spawn')
            worker = ctx.Process(target=worker_advance_then_exit,
                                 args=(str(source_path), str(target_path), 'red', 8))
            worker.start()
            worker.join(timeout=60)
            self.assertEqual(worker.exitcode, 0)

            # Reopened instance resumes; source still serves revision 1.
            reopened = LiveTransfer(Catalog(source_path), Catalog(target_path), 'red')
            self.assertEqual(reopened.resolve('/live'), ('source', 1, 'new-target'))
            self.assertEqual(reopened.resolve('/old'), ('source', 1, None))
            self.assertEqual(source.resolve('red', '/api'), 'api-v2')
            state = target._connect()
            with state as db:
                ready = db.execute('SELECT ready_revision,state FROM _transfer_registry WHERE tenant=?',
                                   ('red',)).fetchone()
            self.assertEqual(ready, (1, 'active'))

            # Illegal batch: deleting a still-referenced service.
            with self.assertRaises(ValueError):
                reopened.apply(1, services=[('new', None)], routes=[('api', 'api-v3')])
            self.assertEqual(reopened.resolve('/live'), ('source', 1, 'new-target'))
            self.assertEqual(reopened.resolve('/r2'), ('source', 1, 'svc2-target'))

            # Legal revision 2 retargets new.
            self.assertEqual(reopened.apply(1, services=[('new', 'new-v2')]), 2)
            self.assertEqual(reopened.resolve('/live'), ('source', 2, 'new-v2'))

            # Target is only at revision 1, so the switch must wait.
            self.assertEqual(reopened.switch(), 'waiting')
            self.assertEqual(reopened.resolve('/live'), ('source', 2, 'new-v2'))

            # Drain the second batch with bounded advances.
            last = drain(reopened, limit=4)
            self.assertEqual(last['ready_revision'], 2)
            # No further source changes: advancing again is zero work.
            idle = reopened.advance(4)
            self.assertEqual(idle, {'processed': 0, 'ready_revision': 2})

            # The real switch commits, then the operator process exits in the callback.
            worker = ctx.Process(target=worker_switch_then_exit,
                                 args=(str(source_path), str(target_path), 'red'))
            worker.start()
            worker.join(timeout=60)
            self.assertEqual(worker.exitcode, 0)

            # A brand-new process only reads/writes the target side.
            service = LiveTransfer(Catalog(source_path), Catalog(target_path), 'red')
            self.assertEqual(service.resolve('/live'), ('target', 2, 'new-v2'))
            self.assertEqual(service.resolve('/old'), ('target', 2, None))
            self.assertEqual(service.resolve('/api'), ('target', 2, 'api-v2'))
            self.assertEqual(service.switch(), 'target')

            # A service instance created before the switch is now target-bound.
            with self.assertRaises(Conflict):
                reopened.apply(1, services=[('api', 'stale')])
            self.assertEqual(service.apply(2, services=[('api', 'api-v3')]), 3)
            self.assertEqual(service.resolve('/api'), ('target', 3, 'api-v3'))

            # The revision-3 write exists only in the target file.
            self.assertEqual(target.resolve('red', '/api'), 'api-v3')
            self.assertEqual(source.resolve('red', '/api'), 'api-v2')
            # The unrelated target tenant is untouched.
            self.assertEqual(target.resolve('blue', '/ready'), 'blue-backend')
            # Advancing after the switch is rejected.
            with self.assertRaises(Conflict):
                service.advance(4)

    def test_write_and_switch_overlap_across_processes(self):
        import multiprocessing
        ctx = multiprocessing.get_context('spawn')
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            source_path, target_path = temp / 'source.db', temp / 'target.db'
            source, target = Catalog(source_path), Catalog(target_path)
            build_source(source)
            transfer = LiveTransfer(source, target, 'red')
            transfer.begin()
            drain(transfer)  # target holds a complete revision-0 graph

            queue = ctx.Queue()
            writer = ctx.Process(target=worker_writer,
                                 args=(str(source_path), str(target_path), 'red', 0, queue))
            switcher = ctx.Process(target=worker_switcher,
                                   args=(str(source_path), str(target_path), 'red', queue))
            writer.start()
            switcher.start()
            writer.join(timeout=60)
            switcher.join(timeout=60)
            self.assertEqual(writer.exitcode, 0)
            self.assertEqual(switcher.exitcode, 0)
            outcomes = dict(queue.get() for _ in range(2))

            final = LiveTransfer(Catalog(source_path), Catalog(target_path), 'red')
            side, revision, live_target = final.resolve('/live')
            self.assertEqual(revision, 1)
            self.assertEqual(live_target, 'api-target')

            if outcomes['switch'] == 'target':
                # Switch fully committed first: the blocked writer was
                # redirected and its revision-1 write landed on the target.
                self.assertEqual(side, 'target')
                self.assertEqual(outcomes['write'], 1)
                self.assertEqual(_target_service(target, 'red', 'new'), 'overlap-target')
                self.assertIsNone(_target_service(source, 'red', 'new'))
                # The source keeps the handoff-era revision-0 graph.
                self.assertEqual(source.resolve('red', '/live'), 'api-target')
            else:
                # Write committed first: the stale target could not be published.
                self.assertEqual(outcomes['switch'], 'waiting')
                self.assertEqual(side, 'source')
                self.assertEqual(outcomes['write'], 1)
                self.assertIsNone(_target_service(target, 'red', 'new'))
                drain(final)
                self.assertEqual(final.switch(), 'target')
                self.assertEqual(final.resolve('/live'), ('target', 1, 'api-target'))
                self.assertEqual(_target_service(Catalog(target_path), 'red', 'new'),
                                 'overlap-target')


def _target_service(catalog, tenant, name):
    with catalog._connect() as db:
        row = db.execute('SELECT target FROM services WHERE tenant=? AND name=?',
                         (tenant, name)).fetchone()
    return row[0] if row else None


class LiveTransferRuleTests(unittest.TestCase):
    def _started(self, temp, tenant='red', target_tenant=None):
        source = Catalog(Path(temp) / 'source.db')
        target = Catalog(Path(temp) / 'target.db')
        build_source(source, tenant)
        if target_tenant:
            target.install(Snapshot(target_tenant, (('api', 'blue-backend'),), (('/ready', 'api'),)))
        transfer = LiveTransfer(source, target, tenant)
        transfer.begin()
        return source, target, transfer

    def test_begin_requires_source_tenant(self):
        with TemporaryDirectory() as temp:
            transfer = LiveTransfer(Catalog(Path(temp) / 's.db'),
                                    Catalog(Path(temp) / 't.db'), 'ghost')
            with self.assertRaises(KeyError):
                transfer.begin()

    def test_target_tenant_from_elsewhere_conflicts_and_is_kept(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            source, target = Catalog(temp / 's.db'), Catalog(temp / 't.db')
            build_source(source, 'red')
            target.install(Snapshot('red', (('api', 'foreign'),), (('/x', 'api'),)))
            with self.assertRaises(Conflict):
                LiveTransfer(source, target, 'red').begin()
            self.assertEqual(target.resolve('red', '/x'), 'foreign')

    def test_same_file_pair_and_tenant_reattaches(self):
        with TemporaryDirectory() as temp:
            source, target, transfer = self._started(temp)
            transfer.apply(0, services=[('api', 'bumped')])
            again = LiveTransfer(Catalog(source.path), Catalog(target.path), 'red')
            again.begin()
            self.assertEqual(again.resolve('/live'), ('source', 1, 'bumped'))

    def test_reattach_to_different_file_pair_conflicts(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            source, target, transfer = self._started(temp)
            other = Catalog(temp / 'other.db')
            with self.assertRaises(Conflict):
                LiveTransfer(source, other, 'red').begin()

    def test_identical_source_and_target_files_rejected(self):
        with TemporaryDirectory() as temp:
            db = Catalog(Path(temp) / 'only.db')
            with self.assertRaises(ValueError):
                LiveTransfer(db, db, 'red')

    def test_advance_limit_validation(self):
        with TemporaryDirectory() as temp:
            _, _, transfer = self._started(temp)
            for bad in (MIN_ADVANCE_LIMIT - 1, MAX_ADVANCE_LIMIT + 1, True, 4.0, '8'):
                with self.assertRaises(ValueError):
                    transfer.advance(bad)

    def test_advance_never_exceeds_limit_and_converges(self):
        with TemporaryDirectory() as temp:
            _, _, transfer = self._started(temp)
            total = 0
            for _ in range(100):
                result = transfer.advance(MIN_ADVANCE_LIMIT)
                self.assertLessEqual(result['processed'], MIN_ADVANCE_LIMIT)
                total += result['processed']
                if result['processed'] == 0:
                    self.assertEqual(result['ready_revision'], 0)
                    break
            # Seven services + six routes at two units each.
            self.assertEqual(total, 2 * (7 + 6))

    def test_expected_revision_rules(self):
        with TemporaryDirectory() as temp:
            _, _, transfer = self._started(temp)
            for bad in (-1, True, 1.0, '0'):
                with self.assertRaises(ValueError):
                    transfer.apply(bad, services=[('api', 'x')])
            with self.assertRaises(Conflict):
                transfer.apply(9, services=[('api', 'x')])

    def test_batch_shape_and_value_validation(self):
        with TemporaryDirectory() as temp:
            _, _, transfer = self._started(temp)
            with self.assertRaises(ValueError):
                transfer.apply(0, services=[('api', 'x')] * (MAX_BATCH_CHANGES + 1))
            with self.assertRaises(ValueError):
                transfer.apply(0, services=[('api', 'x'), ('api', 'y')])
            with self.assertRaises(ValueError):
                transfer.apply(0, services=[('', 'x')])
            with self.assertRaises(ValueError):
                transfer.apply(0, services=[('api', '')])
            with self.assertRaises(ValueError):
                transfer.apply(0, services=[('api', 'x' * (MAX_TEXT_LEN + 1))])
            with self.assertRaises(ValueError):
                transfer.apply(0)
            # Nothing was committed.
            self.assertEqual(transfer.resolve('/api'), ('source', 0, 'api-target'))

    def test_dangling_reference_rolls_back_whole_batch(self):
        with TemporaryDirectory() as temp:
            _, _, transfer = self._started(temp)
            with self.assertRaises(ValueError):
                transfer.apply(0, services=[('svc2', None)], routes=[('/new', 'ghost')])
            self.assertEqual(transfer.resolve('/r2'), ('source', 0, 'svc2-target'))

    def test_graph_caps_enforced(self):
        with TemporaryDirectory() as temp:
            source = Catalog(Path(temp) / 'source.db')
            target = Catalog(Path(temp) / 'target.db')
            services = tuple((f's{i}', f't{i}') for i in range(MAX_GRAPH_ITEMS))
            routes = (('/keep', 's0'),)
            source.install(Snapshot('red', services, routes))
            transfer = LiveTransfer(source, target, 'red')
            transfer.begin()
            with self.assertRaises(ValueError):
                transfer.apply(0, services=[('onemore', 'x')])

    def test_delete_missing_key_is_noop_but_advances_revision(self):
        with TemporaryDirectory() as temp:
            _, _, transfer = self._started(temp)
            self.assertEqual(transfer.apply(0, services=[('absent', None)]), 1)
            self.assertEqual(transfer.resolve('/live'), ('source', 1, 'api-target'))

    def test_swap_inside_one_batch_is_allowed(self):
        with TemporaryDirectory() as temp:
            source, target, transfer = self._started(temp)
            revision = transfer.apply(
                0,
                services=[('old', None), ('new', 'new-target')],
                routes=[('/old', None), ('/live', 'new')],
            )
            self.assertEqual(revision, 1)
            self.assertEqual(transfer.resolve('/live'), ('source', 1, 'new-target'))
            drain(transfer)
            self.assertEqual(transfer.switch(), 'target')
            self.assertEqual(target.resolve('red', '/live'), 'new-target')

    def test_pre_switch_batch_cap(self):
        with TemporaryDirectory() as temp:
            source, target, transfer = self._started(temp)
            with source._connect(write=True) as db:
                db.execute('UPDATE _transfer_registry SET batch_count=? WHERE tenant=?',
                           (MAX_PRE_SWITCH_BATCHES, 'red'))
            with self.assertRaises(Conflict):
                transfer.apply(0, services=[('api', 'x')])

    def test_post_switch_writes_are_unlimited_and_target_only(self):
        with TemporaryDirectory() as temp:
            source, target, transfer = self._started(temp)
            drain(transfer)
            self.assertEqual(transfer.switch(), 'target')
            revision = transfer.apply(0, services=[('api', 'once')])
            self.assertEqual(revision, 1)
            self.assertEqual(source.resolve('red', '/api'), 'api-target')
            self.assertEqual(target.resolve('red', '/api'), 'once')

    def test_resolve_validation_and_side_flip(self):
        with TemporaryDirectory() as temp:
            _, _, transfer = self._started(temp)
            for bad in ('', None, 7):
                with self.assertRaises(ValueError):
                    transfer.resolve(bad)
            self.assertEqual(transfer.resolve('/missing'), ('source', 0, None))
            drain(transfer)
            self.assertEqual(transfer.switch(), 'target')
            self.assertEqual(transfer.resolve('/missing'), ('target', 0, None))

    def test_advance_after_switch_conflicts(self):
        with TemporaryDirectory() as temp:
            _, _, transfer = self._started(temp)
            drain(transfer)
            transfer.switch()
            with self.assertRaises(Conflict):
                transfer.advance(4)

    def test_half_copied_graph_is_not_ready(self):
        with TemporaryDirectory() as temp:
            _, target, transfer = self._started(temp)
            transfer.advance(6)
            with target._connect() as db:
                ready = db.execute('SELECT ready_revision FROM _transfer_registry WHERE tenant=?',
                                   ('red',)).fetchone()[0]
            self.assertIsNone(ready)

    def test_progress_survives_reopen(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            source, target, transfer = self._started(temp)
            transfer.advance(6)
            resumed = LiveTransfer(Catalog(source.path), Catalog(target.path), 'red')
            result = drain(resumed)
            self.assertEqual(result['ready_revision'], 0)

    def test_on_commit_fires_after_commit_without_lock(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            events = []

            def hook(operation, revision):
                # The committed row must already be visible through a new connection.
                db = sqlite3.connect(str(temp / 't.db'))
                row = db.execute('SELECT ready_revision FROM _transfer_registry WHERE tenant=?',
                                 ('red',)).fetchone()
                db.close()
                events.append((operation, revision, row[0]))

            source, target = Catalog(temp / 's.db'), Catalog(temp / 't.db')
            build_source(source)
            transfer = LiveTransfer(source, target, 'red', on_commit=hook)
            transfer.begin()
            drain(transfer)
            self.assertIn(('advance', 0, 0), events)
            self.assertEqual(transfer.switch(), 'target')
            self.assertIn(('switch', 0, 0), events)

    def test_switch_resumes_after_crash_between_fence_and_target_commit(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            source, target, transfer = self._started(temp)
            drain(transfer)
            # Simulate a process that died after fencing the source.
            with source._connect(write=True) as db:
                db.execute("UPDATE _transfer_registry SET state='switching' WHERE tenant=?", ('red',))
            with target._connect(write=True) as db:
                db.execute("UPDATE _transfer_registry SET state='switching' WHERE tenant=?", ('red',))
            resumed = LiveTransfer(Catalog(source.path), Catalog(target.path), 'red')
            # Reads still come from the source until the switch concludes.
            self.assertEqual(resumed.resolve('/live'), ('source', 0, 'api-target'))
            self.assertEqual(resumed.switch(), 'target')
            self.assertEqual(resumed.resolve('/live'), ('target', 0, 'api-target'))

    def test_crash_after_source_switched_before_target_switched(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            source, target, transfer = self._started(temp)
            drain(transfer)
            transfer.switch()
            # Reopen and then simulate the target losing its final commit.
            with target._connect(write=True) as db:
                db.execute("UPDATE _transfer_registry SET state='switching' WHERE tenant=?", ('red',))
            reopened = LiveTransfer(Catalog(source.path), Catalog(target.path), 'red')
            # A reopened process must reconcile and read the target side.
            self.assertEqual(reopened.resolve('/live'), ('target', 0, 'api-target'))
            # And writes land on the target revision chain.
            self.assertEqual(reopened.apply(0, services=[('api', 'later')]), 1)
            self.assertEqual(source.resolve('red', '/api'), 'api-target')
            self.assertEqual(target.resolve('red', '/api'), 'later')

    def test_stale_switching_fence_reverts_when_source_advanced(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            source, target, transfer = self._started(temp)
            drain(transfer)
            with source._connect(write=True) as db:
                db.execute("UPDATE _transfer_registry SET state='switching' WHERE tenant=?", ('red',))
            with target._connect(write=True) as db:
                db.execute("UPDATE _transfer_registry SET state='switching' WHERE tenant=?", ('red',))
            # A writer committed revision 1 while the old operator was dead.
            transfer.apply(0, services=[('api', 'newer')])
            resumed = LiveTransfer(Catalog(source.path), Catalog(target.path), 'red')
            self.assertEqual(resumed.switch(), 'waiting')
            self.assertEqual(resumed.resolve('/api'), ('source', 1, 'newer'))
            drain(resumed)
            self.assertEqual(resumed.switch(), 'target')
            self.assertEqual(target.resolve('red', '/api'), 'newer')

    def test_target_keeps_other_tenants_throughout(self):
        with TemporaryDirectory() as temp:
            source, target, transfer = self._started(temp, target_tenant='blue')
            drain(transfer)
            transfer.switch()
            self.assertEqual(target.resolve('blue', '/ready'), 'blue-backend')
            self.assertEqual(transfer.resolve('/ready'), ('target', 0, None))

    def test_switch_rejects_stale_target_after_new_source_revision(self):
        with TemporaryDirectory() as temp:
            _, _, transfer = self._started(temp)
            drain(transfer)  # ready at revision 0
            transfer.apply(0, services=[('api', 'fresh')])
            self.assertEqual(transfer.switch(), 'waiting')
            drain(transfer)
            self.assertEqual(transfer.switch(), 'target')

    def test_reattach_after_switch_never_moves_back(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            source, target, transfer = self._started(temp)
            drain(transfer)
            transfer.switch()
            reopened = LiveTransfer(Catalog(source.path), Catalog(target.path), 'red')
            reopened.begin()
            self.assertEqual(reopened.resolve('/live')[0], 'target')
            self.assertEqual(reopened.switch(), 'target')


if __name__ == '__main__':
    unittest.main(verbosity=2)
