"""Regression tests for the tenant-scoped WaveRollout staged release.

The first two test classes reproduce the two local-check narratives from the
task statement (the 8/8/8 red narrative with the withdraw/re-allow sequence,
and the 128-service capacity pair: feasible with existing east/west
equivalents, blocked when no west equivalent exists).  The contract class
covers registration identity rules, approval state machine, persistence and
tenant isolation; the multiprocessing class proves independent processes can
drive and observe the same SQLite-backed protocol.
"""
import multiprocessing
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

from tenant_transfer import (  # noqa: E402
    MAX_BATCH_CHANGES,
    MAX_GRAPH_ITEMS,
    MAX_TEXT_LEN,
    Catalog,
    Conflict,
    Snapshot,
    WaveRollout,
)

OLD_TARGET = 'east'
NEW_TARGET = 'west'


# --------------------------------------------------------------------- helpers
def graph_snapshot(catalog, tenant='red'):
    with catalog._connect() as db:
        services = dict(db.execute(
            'SELECT name, target FROM services WHERE tenant=?', (tenant,)))
        routes = dict(db.execute(
            'SELECT path, service FROM routes WHERE tenant=?', (tenant,)))
        counts = (
            db.execute('SELECT COUNT(*) FROM services WHERE tenant=?', (tenant,)).fetchone()[0],
            db.execute('SELECT COUNT(*) FROM routes WHERE tenant=?', (tenant,)).fetchone()[0],
        )
    return services, routes, counts


def change_count(before, after):
    bs, br, _ = before
    as_, ar, _ = after
    changes = 0
    for name in set(bs) | set(as_):
        if bs.get(name) != as_.get(name):
            changes += 1
    for path in set(br) | set(ar):
        if br.get(path) != ar.get(path):
            changes += 1
    return changes


def assert_wave_invariants(testcase, catalog, wave_paths, *,
                          old_target=OLD_TARGET, new_target=NEW_TARGET,
                          tenant='red'):
    """Every committed graph: each wave is uniformly old or new, waves cut to
    the new target in an ordered prefix, and the 128/128 caps hold."""
    vectors = []
    for paths in wave_paths:
        targets = {catalog.resolve(tenant, path) for path in paths}
        testcase.assertTrue(targets <= {old_target, new_target}, targets)
        testcase.assertEqual(len(targets), 1, 'wave split across targets: %r' % targets)
        vectors.append(next(iter(targets)))
    seen_old = False
    for vector in vectors:
        if vector == old_target:
            seen_old = True
        else:  # the wave is on the new target
            testcase.assertFalse(seen_old, 'waves cut over out of order: %r' % vectors)
    _services, _routes, (service_count, route_count) = graph_snapshot(catalog, tenant)
    testcase.assertLessEqual(service_count, MAX_GRAPH_ITEMS)
    testcase.assertLessEqual(route_count, MAX_GRAPH_ITEMS)
    return vectors


def build_narrative_graph(path):
    """red: pilot/general/partner 8 paths each -> api -> east; legacy -> east
    with the untouched /keep route; plus an isolated blue tenant."""
    catalog = Catalog(path)
    pilot = tuple('/pilot-%02d' % i for i in range(8))
    general = tuple('/general-%02d' % i for i in range(8))
    partner = tuple('/partner-%02d' % i for i in range(8))
    routes = [('/keep', 'legacy')]
    routes.extend((path, 'api') for path in pilot + general + partner)
    catalog.install(Snapshot(
        'red',
        (('api', OLD_TARGET), ('legacy', OLD_TARGET)),
        tuple(routes)))
    catalog.install(Snapshot(
        'blue', (('api', 'blue-east'),), (('/blue/ready', 'api'),)))
    return catalog, pilot, general, partner


def build_full_graph(path, *, blocked_variant=False):
    """Exactly 128 services.  pilot 8, general/partner 9 each.

    The feasible fixture has legacy=east and ready=west.  The blocked variant
    changes ready to a target distinct from both east and west and every
    filler has its own non-west target.
    """
    catalog = Catalog(path)
    pilot = tuple('/pilot-%02d' % i for i in range(8))
    general = tuple('/general-%02d' % i for i in range(9))
    partner = tuple('/partner-%02d' % i for i in range(9))
    ready_target = 'north' if blocked_variant else NEW_TARGET
    services = [('api', OLD_TARGET), ('legacy', OLD_TARGET), ('ready', ready_target)]
    routes = [('/keep', 'legacy'), ('/ready', 'ready')]
    for i in range(125):
        services.append(('fill%03d' % i, 'filler-target-%03d' % i))
    routes.extend((path, 'api') for path in pilot + general + partner)
    catalog.install(Snapshot('red', tuple(services), tuple(routes)))
    return catalog, pilot, general, partner


def drive_sequential(testcase, wave_rollout, catalog, release_id, wave_names,
                     wave_paths, *, old_target=OLD_TARGET, new_target=NEW_TARGET,
                     max_steps=1000):
    """Approve waves in order and advance one batch per call, checking the
    eight-change budget and all online invariants after every call.  Approval
    calls are idempotent: a wave already approved (e.g. after a reopen) may
    return ``False``."""
    max_diff = 0
    steps = 0
    for index, name in enumerate(wave_names):
        allowed = wave_rollout.set_allowed(release_id, name, True)
        testcase.assertIn(allowed, (True, False))
        cut = False
        for _ in range(max_steps):
            before = graph_snapshot(catalog)
            result = wave_rollout.advance(release_id)
            after = graph_snapshot(catalog)
            diff = change_count(before, after)
            max_diff = max(max_diff, diff)
            testcase.assertLessEqual(diff, MAX_BATCH_CHANGES,
                                     'advance produced %d changes' % diff)
            assert_wave_invariants(
                testcase, catalog, wave_paths,
                old_target=old_target, new_target=new_target)
            steps += 1
            if result == 'blocked':
                return {'blocked': True, 'steps': steps, 'max_diff': max_diff}
            if all(catalog.resolve('red', path) == new_target
                   for path in wave_paths[index]):
                cut = True
                break
            testcase.assertIn(result, ('progressed', 'waiting'))
        testcase.assertTrue(cut, 'wave %r never reached the new target' % name)

    for _ in range(max_steps):
        before = graph_snapshot(catalog)
        result = wave_rollout.advance(release_id)
        after = graph_snapshot(catalog)
        diff = change_count(before, after)
        max_diff = max(max_diff, diff)
        testcase.assertLessEqual(diff, MAX_BATCH_CHANGES)
        assert_wave_invariants(
            testcase, catalog, wave_paths,
            old_target=old_target, new_target=new_target)
        steps += 1
        if result == 'complete':
            break
        testcase.assertEqual(result, 'progressed')
    testcase.assertEqual(wave_rollout.advance(release_id), 'complete')
    return {'blocked': False, 'steps': steps, 'max_diff': max_diff}


# ------------------------------------------------------------- cross-process
def _withdraw_worker(path, release_id, wave, queue):
    try:
        rollout = WaveRollout(Catalog(path), 'red')
        queue.put(('withdraw', rollout.set_allowed(release_id, wave, False)))
    except BaseException as exc:  # report across the process boundary
        queue.put(('error', '%s: %s' % (type(exc).__name__, exc)))
        raise


def _allow_worker(path, release_id, wave, allowed, queue):
    try:
        rollout = WaveRollout(Catalog(path), 'red')
        queue.put(('allow', rollout.set_allowed(release_id, wave, allowed)))
    except BaseException as exc:
        queue.put(('error', '%s: %s' % (type(exc).__name__, exc)))
        raise


def _full_driver_worker(path, spec, queue):
    """Spawn target: run a complete release in a fresh process, reopening the
    protocol mid-way through a brand-new WaveRollout instance."""
    try:
        catalog = Catalog(path)
        names = [name for name, _paths in spec]
        paths = [tuple(ps) for _name, ps in spec]
        waves = tuple((name, tuple(ps)) for name, ps in spec)
        rollout = WaveRollout(catalog, 'red')
        assert rollout.begin('mp-release', 'api', NEW_TARGET, waves) is True

        max_diff = 0
        steps = 0
        for index, name in enumerate(names):
            assert rollout.set_allowed('mp-release', name, True) is True
            if index == 1:
                # A new process/instance resumes the persisted protocol.
                rollout = WaveRollout(Catalog(path), 'red')
            cut = False
            for _ in range(500):
                before = graph_snapshot(catalog)
                result = rollout.advance('mp-release')
                after = graph_snapshot(catalog)
                diff = change_count(before, after)
                assert diff <= MAX_BATCH_CHANGES, diff
                max_diff = max(max_diff, diff)
                vectors = []
                for wave_paths in paths:
                    targets = {catalog.resolve('red', p) for p in wave_paths}
                    assert len(targets) == 1 and targets <= {OLD_TARGET, NEW_TARGET}
                    vectors.append(next(iter(targets)))
                seen_old = False
                for vector in vectors:
                    if vector == OLD_TARGET:
                        seen_old = True
                    else:
                        assert not seen_old, vectors
                steps += 1
                if result == 'blocked':
                    queue.put(('blocked', {'steps': steps}))
                    return
                if all(catalog.resolve('red', p) == NEW_TARGET for p in paths[index]):
                    cut = True
                    break
            assert cut
        for _ in range(500):
            before = graph_snapshot(catalog)
            result = rollout.advance('mp-release')
            after = graph_snapshot(catalog)
            max_diff = max(max_diff, change_count(before, after))
            steps += 1
            if result == 'complete':
                break
        final_services, final_routes, counts = graph_snapshot(catalog)
        queue.put(('done', {
            'steps': steps,
            'max_diff': max_diff,
            'services': counts[0],
            'routes': counts[1],
            'api_target': final_services['api'],
            'all_home': all(final_routes[p] == 'api' for ps in paths for p in ps),
            'temp_left': [n for n in final_services if n.startswith('_wave_tmp_')],
            'replay': WaveRollout(Catalog(path), 'red').advance('mp-release'),
        }))
    except BaseException as exc:
        queue.put(('error', '%s: %s' % (type(exc).__name__, exc)))
        raise


# ------------------------------------------------------------------- narratives
class WaveRolloutNarrativeTests(unittest.TestCase):
    def test_red_eight_eight_eight_with_withdraw_and_reopen(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'catalog.db'
            catalog, pilot, general, partner = build_narrative_graph(path)
            all_paths = pilot + general + partner
            wave_names = ('pilot', 'general', 'partner')
            wave_paths = (pilot, general, partner)
            waves = tuple(zip(wave_names, wave_paths))
            release_id = 'red-cutover-1'

            rollout = WaveRollout(catalog, 'red')
            self.assertTrue(rollout.begin(release_id, 'api', NEW_TARGET, waves))
            # Re-registering the identical identity/parameters is a replay no-op.
            self.assertFalse(rollout.begin(release_id, 'api', NEW_TARGET, waves))

            # Nothing is approved yet: advancing only waits and changes nothing.
            before = graph_snapshot(catalog)
            self.assertEqual(rollout.advance(release_id), 'waiting')
            self.assertEqual(graph_snapshot(catalog), before)

            # Only the earliest wave can be released.
            self.assertTrue(rollout.set_allowed(release_id, 'pilot', True))
            self.assertFalse(rollout.set_allowed(release_id, 'pilot', True))
            with self.assertRaises(Conflict):
                rollout.set_allowed(release_id, 'general', True)

            # First push after pilot approval: at most eight changes and every
            # wave still resolves to east (the new carrier cannot be introduced
            # together with an eight-path cut in one batch).
            before = graph_snapshot(catalog)
            first = rollout.advance(release_id)
            after = graph_snapshot(catalog)
            self.assertEqual(first, 'progressed')
            self.assertLessEqual(change_count(before, after), MAX_BATCH_CHANGES)
            self.assertTrue(all(catalog.resolve('red', p) == OLD_TARGET for p in all_paths))
            assert_wave_invariants(self, catalog, wave_paths)

            # An independently opened instance withdraws pilot before it is
            # effective; the next advance waits and leaves the graph untouched.
            other = WaveRollout(Catalog(path), 'red')
            self.assertTrue(other.set_allowed(release_id, 'pilot', False))
            waiting_before = graph_snapshot(catalog)
            self.assertEqual(rollout.advance(release_id), 'waiting')
            self.assertEqual(graph_snapshot(catalog), waiting_before)
            self.assertEqual(other.advance(release_id), 'waiting')

            # Re-approve from the independent instance and drive pilot through.
            self.assertTrue(other.set_allowed(release_id, 'pilot', True))
            pilot_steps = 0
            while True:
                before = graph_snapshot(catalog)
                result = rollout.advance(release_id)
                after = graph_snapshot(catalog)
                self.assertLessEqual(change_count(before, after), MAX_BATCH_CHANGES)
                assert_wave_invariants(self, catalog, wave_paths)
                pilot_steps += 1
                if all(catalog.resolve('red', p) == NEW_TARGET for p in pilot):
                    break
                self.assertIn(result, ('progressed', 'waiting'))
            self.assertGreaterEqual(pilot_steps, 1)
            self.assertTrue(all(catalog.resolve('red', p) == NEW_TARGET for p in pilot))
            self.assertTrue(all(catalog.resolve('red', p) == OLD_TARGET
                                for p in general + partner))

            # An effective wave cannot be withdrawn; re-allow is a no-op False.
            with self.assertRaises(Conflict):
                rollout.set_allowed(release_id, 'pilot', False)
            self.assertFalse(rollout.set_allowed(release_id, 'pilot', True))

            # Release the remaining waves in order, checking every step.
            summary = drive_sequential(
                self, rollout, catalog, release_id,
                ('general', 'partner'), (general, partner))
            # drive_sequential already advanced general/partner; its final
            # drain also completes the cleanup of pilot's carrier mechanics.
            self.assertFalse(summary['blocked'])
            self.assertLessEqual(summary['max_diff'], MAX_BATCH_CHANGES)

            self._assert_final_red(catalog, all_paths)

            # Reopened process: repeated advance stays complete and changes nothing.
            reopened = WaveRollout(Catalog(path), 'red')
            self.assertEqual(reopened.advance(release_id), 'complete')
            final_before = graph_snapshot(catalog)
            self.assertEqual(reopened.advance(release_id), 'complete')
            self.assertEqual(graph_snapshot(catalog), final_before)

            # Same identity with changed parameters is a conflict even after
            # completion; a brand-new identity may replace the completed record.
            with self.assertRaises(Conflict):
                rollout.begin(release_id, 'api', OLD_TARGET, waves)
            replacement_waves = (
                ('pilot', pilot), ('general', general), ('partner', partner))
            self.assertTrue(rollout.begin('red-cutover-back', 'api', OLD_TARGET,
                                           replacement_waves))
            back = drive_sequential(
                self, rollout, catalog, 'red-cutover-back',
                wave_names, wave_paths,
                old_target=NEW_TARGET, new_target=OLD_TARGET)
            self.assertFalse(back['blocked'])
            services, routes, counts = graph_snapshot(catalog)
            self.assertEqual(services['api'], OLD_TARGET)
            self.assertTrue(all(routes[p] == 'api' for p in all_paths))
            self.assertFalse([n for n in services if n.startswith('_wave_tmp_')])
            self.assertEqual(counts[0], 2)
            self.assertEqual(counts[1], 25)

    def _assert_final_red(self, catalog, all_paths):
        snapshot = catalog.capture('red')
        services = dict(snapshot.services)
        routes = dict(snapshot.routes)
        self.assertEqual(services['api'], NEW_TARGET)
        self.assertTrue(all(routes[path] == 'api' for path in all_paths))
        self.assertFalse([name for name in services if name.startswith('_wave_tmp_')])
        # The unrelated old service and its original route keep their behavior.
        self.assertEqual(services['legacy'], OLD_TARGET)
        self.assertEqual(routes['/keep'], 'legacy')
        self.assertEqual(catalog.resolve('red', '/keep'), OLD_TARGET)
        # The other tenant is completely untouched.
        blue = catalog.capture('blue')
        self.assertEqual(blue.services, (('api', 'blue-east'),))
        self.assertEqual(blue.routes, (('/blue/ready', 'api'),))
        self.assertEqual(catalog.resolve('blue', '/blue/ready'), 'blue-east')
        _services, _routes, counts = graph_snapshot(catalog)
        self.assertEqual(counts, (2, 25))


class WaveRolloutCapacityTests(unittest.TestCase):
    def test_full_128_services_completes_with_existing_equivalents(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'catalog.db'
            catalog, pilot, general, partner = build_full_graph(path)
            wave_paths = (pilot, general, partner)
            wave_names = ('pilot', 'general', 'partner')
            waves = tuple(zip(wave_names, wave_paths))
            self.assertEqual(graph_snapshot(catalog)[2], (128, 28))

            rollout = WaveRollout(catalog, 'red')
            self.assertTrue(rollout.begin('cap-ok', 'api', NEW_TARGET, waves))

            saw_api_flip_back = False
            previous_api_target = OLD_TARGET
            max_diff = 0
            steps = 0
            for index, name in enumerate(wave_names):
                self.assertTrue(rollout.set_allowed('cap-ok', name, True))
                cut = False
                for _ in range(500):
                    before = graph_snapshot(catalog)
                    result = rollout.advance('cap-ok')
                    after = graph_snapshot(catalog)
                    diff = change_count(before, after)
                    max_diff = max(max_diff, diff)
                    self.assertLessEqual(diff, MAX_BATCH_CHANGES)
                    assert_wave_invariants(self, catalog, wave_paths)
                    steps += 1

                    api_target = after[0]['api']
                    if previous_api_target == NEW_TARGET and api_target == OLD_TARGET:
                        # The hinted handoff: api returns to east while the
                        # already effective waves stay on the west equivalent.
                        saw_api_flip_back = True
                        self.assertTrue(
                            all(catalog.resolve('red', p) == NEW_TARGET
                                for p in pilot))
                    previous_api_target = api_target

                    if result == 'blocked':
                        self.fail('feasible capacity fixture was reported blocked')
                    if all(catalog.resolve('red', p) == NEW_TARGET
                           for p in wave_paths[index]):
                        cut = True
                        break
                self.assertTrue(cut)
            for _ in range(500):
                before = graph_snapshot(catalog)
                result = rollout.advance('cap-ok')
                after = graph_snapshot(catalog)
                max_diff = max(max_diff, change_count(before, after))
                assert_wave_invariants(self, catalog, wave_paths)
                steps += 1
                if result == 'complete':
                    break
            self.assertEqual(rollout.advance('cap-ok'), 'complete')

            self.assertTrue(saw_api_flip_back,
                            'expected the api carrier to flip back to east mid-rollout')
            self.assertLessEqual(max_diff, MAX_BATCH_CHANGES)
            services, routes, counts = graph_snapshot(catalog)
            self.assertEqual(counts[0], MAX_GRAPH_ITEMS, 'service count must stay 128')
            self.assertEqual(services['api'], NEW_TARGET)
            self.assertTrue(all(routes[p] == 'api' for p in pilot + general + partner))
            self.assertFalse([n for n in services if n.startswith('_wave_tmp_')])
            self.assertEqual(services['legacy'], OLD_TARGET)
            self.assertEqual(services['ready'], NEW_TARGET)
            self.assertEqual(catalog.resolve('red', '/keep'), OLD_TARGET)
            self.assertEqual(catalog.resolve('red', '/ready'), NEW_TARGET)
            self.assertEqual(WaveRollout(Catalog(path), 'red').advance('cap-ok'),
                             'complete')

    def test_full_128_without_west_equivalent_blocks_first_advance(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'catalog.db'
            catalog, pilot, general, partner = build_full_graph(path, blocked_variant=True)
            wave_paths = (pilot, general, partner)
            waves = (('pilot', pilot), ('general', general), ('partner', partner))
            self.assertEqual(graph_snapshot(catalog)[2][0], 128)
            self.assertEqual(catalog.resolve('red', '/ready'), 'north')

            rollout = WaveRollout(catalog, 'red')
            self.assertTrue(rollout.begin('cap-blocked', 'api', NEW_TARGET, waves))
            self.assertTrue(rollout.set_allowed('cap-blocked', 'pilot', True))

            before = graph_snapshot(catalog)
            result = rollout.advance('cap-blocked')
            after = graph_snapshot(catalog)
            self.assertEqual(result, 'blocked')
            self.assertEqual(before, after, 'blocked must keep the whole graph')
            self.assertTrue(all(catalog.resolve('red', p) == OLD_TARGET
                                for p in pilot + general + partner))
            # The verdict is durable and repeatable; no plan was committed.
            self.assertEqual(rollout.advance('cap-blocked'), 'blocked')
            with catalog._connect() as db:
                status = db.execute(
                    'SELECT status, plan_json FROM _wave_releases '
                    'WHERE tenant=? AND release_id=?', ('red', 'cap-blocked')).fetchone()
            self.assertEqual(status[0], 'blocked')
            self.assertIsNone(status[1])
            # Withdrawal and re-approval cannot manufacture a feasible plan.
            self.assertTrue(rollout.set_allowed('cap-blocked', 'pilot', False))
            self.assertTrue(rollout.set_allowed('cap-blocked', 'pilot', True))
            self.assertEqual(rollout.advance('cap-blocked'), 'blocked')
            self.assertEqual(graph_snapshot(catalog), after)


class WaveRolloutContractTests(unittest.TestCase):
    def _small_catalog(self, temp, name='contract.db'):
        path = Path(temp) / name
        catalog = Catalog(path)
        w0 = ('/a', '/b', '/c')
        w1 = ('/d', '/e')
        catalog.install(Snapshot(
            'red', (('api', 'east'), ('legacy', 'east')),
            (('/keep', 'legacy'),) + tuple((p, 'api') for p in w0 + w1)))
        return catalog, path, w0, w1

    def test_constructor_inputs(self):
        with TemporaryDirectory() as temp:
            catalog = Catalog(Path(temp) / 'c.db')
            with self.assertRaises(ValueError):
                WaveRollout(object(), 'red')
            for bad_tenant in ('', 123, None, 'x' * (MAX_TEXT_LEN + 1)):
                with self.assertRaises(ValueError):
                    WaveRollout(catalog, bad_tenant)

    def test_begin_shape_and_partition_validation(self):
        with TemporaryDirectory() as temp:
            catalog, _path, w0, w1 = self._small_catalog(temp)
            rollout = WaveRollout(catalog, 'red')
            good = (('w0', w0), ('w1', w1))
            with self.assertRaises(ValueError):
                rollout.begin('', 'api', 'west', good)
            with self.assertRaises(ValueError):
                rollout.begin('r' * (MAX_TEXT_LEN + 1), 'api', 'west', good)
            with self.assertRaises(ValueError):
                rollout.begin('r1', '', 'west', good)
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'east', good)  # same target
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 123, good)
            # Wave tuple shape.
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west', (('w0', w0),))  # only one wave
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west',
                              (('w0', w0), ('w1', w1), ('w2', ('/x',)), ('w3', ('/y',))))
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west', (('w0', list(w0)), ('w1', w1)))
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west', (('', w0), ('w1', w1)))
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west', (('w0', ()), ('w1', w1)))
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west',
                              (('w0', ('/a',) * 17), ('w1', w1)))
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west', (('w0', ('/a', '/a')), ('w1', w1)))
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west',
                              (('w0', w0), ('w1', ('/d', '/a'))))  # cross-wave dup
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west', (('same', w0), ('same', w1)))
            # Partition must equal exactly the paths referencing api.
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west',
                              (('w0', ('/a', '/b')), ('w1', w1)))  # missing /c
            with self.assertRaises(ValueError):
                rollout.begin('r1', 'api', 'west',
                              (('w0', w0 + ('/ghost',)), ('w1', w1)))  # extra path
            # No registration survived the failed calls.
            with self.assertRaises(KeyError):
                rollout.set_allowed('r1', 'w0', True)

    def test_begin_missing_tenant_service_release_wave(self):
        with TemporaryDirectory() as temp:
            catalog = Catalog(Path(temp) / 'c.db')
            ghost = WaveRollout(catalog, 'ghost')
            with self.assertRaises(KeyError):
                ghost.begin('r', 'api', 'west',
                            (('w0', ('/a',)), ('w1', ('/b',))))
            catalog, _path, w0, w1 = self._small_catalog(temp)
            rollout = WaveRollout(catalog, 'red')
            with self.assertRaises(KeyError):
                rollout.begin('r', 'missing-service', 'west',
                              (('w0', w0), ('w1', w1)))
            self.assertTrue(rollout.begin('r', 'api', 'west',
                                          (('w0', w0), ('w1', w1))))
            with self.assertRaises(KeyError):
                rollout.set_allowed('missing-release', 'w0', True)
            with self.assertRaises(KeyError):
                rollout.advance('missing-release')
            with self.assertRaises(KeyError):
                rollout.set_allowed('r', 'missing-wave', True)
            with self.assertRaises(ValueError):
                rollout.set_allowed('r', 'w0', 1)
            with self.assertRaises(ValueError):
                rollout.set_allowed('r', 'w0', 'yes')
            with self.assertRaises(ValueError):
                rollout.set_allowed('', 'w0', True)
            with self.assertRaises(ValueError):
                rollout.advance('')

    def test_identity_replay_conflict_and_completed_replacement(self):
        with TemporaryDirectory() as temp:
            catalog, path, w0, w1 = self._small_catalog(temp)
            rollout = WaveRollout(catalog, 'red')
            waves = (('w0', w0), ('w1', w1))
            self.assertTrue(rollout.begin('r1', 'api', 'west', waves))
            self.assertFalse(rollout.begin('r1', 'api', 'west', waves))
            with self.assertRaises(Conflict):
                rollout.begin('r1', 'api', 'north', waves)
            with self.assertRaises(Conflict):
                rollout.begin('r2', 'api', 'west', waves)  # r1 unfinished

            summary = drive_sequential(self, rollout, catalog, 'r1',
                                       ('w0', 'w1'), (w0, w1))
            self.assertFalse(summary['blocked'])
            self.assertEqual(catalog.resolve('red', '/a'), 'west')
            # Completed record: same identity replay is False even though the
            # service now already carries the requested target.
            self.assertFalse(rollout.begin('r1', 'api', 'west', waves))
            # A new identity replaces the completed record.
            self.assertTrue(rollout.begin('r2', 'api', 'east', waves))
            with self.assertRaises(KeyError):
                rollout.set_allowed('r1', 'w0', True)
            summary2 = drive_sequential(self, rollout, catalog, 'r2',
                                        ('w0', 'w1'), (w0, w1),
                                        old_target='west', new_target='east')
            self.assertFalse(summary2['blocked'])
            self.assertEqual(dict(graph_snapshot(catalog)[0])['api'], 'east')
            self.assertEqual(catalog.resolve('red', '/a'), 'east')
            self.assertEqual(WaveRollout(Catalog(path), 'red').advance('r2'),
                             'complete')

    def test_approval_state_machine_and_persistence_across_reopen(self):
        with TemporaryDirectory() as temp:
            catalog, path, w0, w1 = self._small_catalog(temp)
            rollout = WaveRollout(catalog, 'red')
            waves = (('w0', w0), ('w1', w1))
            rollout.begin('r', 'api', 'west', waves)

            # Later wave cannot be released first.
            with self.assertRaises(Conflict):
                rollout.set_allowed('r', 'w1', True)
            self.assertTrue(rollout.set_allowed('r', 'w0', True))
            self.assertFalse(rollout.set_allowed('r', 'w0', True))
            self.assertTrue(rollout.set_allowed('r', 'w0', False))
            self.assertFalse(rollout.set_allowed('r', 'w0', False))
            self.assertTrue(rollout.set_allowed('r', 'w0', True))

            # One batch is committed before the process restarts.
            before = graph_snapshot(catalog)
            result = rollout.advance('r')
            after = graph_snapshot(catalog)
            self.assertIn(result, ('progressed', 'complete'))
            self.assertLessEqual(change_count(before, after), MAX_BATCH_CHANGES)

            # Reopen through a brand-new instance: the durable approval and
            # plan cursor are visible; the same approval value is a no-op False.
            reopened = WaveRollout(Catalog(path), 'red')
            self.assertFalse(reopened.set_allowed('r', 'w0', True))
            summary = drive_sequential(self, reopened, catalog, 'r',
                                       ('w0', 'w1'), (w0, w1))
            self.assertFalse(summary['blocked'])
            self.assertEqual(reopened.advance('r'), 'complete')
            self.assertEqual(WaveRollout(Catalog(path), 'red').advance('r'),
                             'complete')

    def test_waiting_does_not_touch_graph(self):
        with TemporaryDirectory() as temp:
            catalog, _path, w0, w1 = self._small_catalog(temp)
            rollout = WaveRollout(catalog, 'red')
            rollout.begin('r', 'api', 'west', (('w0', w0), ('w1', w1)))
            before = graph_snapshot(catalog)
            self.assertEqual(rollout.advance('r'), 'waiting')
            self.assertEqual(graph_snapshot(catalog), before)
            rollout.set_allowed('r', 'w0', True)
            self.assertIn(rollout.advance('r'), ('progressed', 'complete'))
            # Withdraw while the first wave is still not fully effective.
            if catalog.resolve('red', w0[0]) != 'west':
                self.assertTrue(rollout.set_allowed('r', 'w0', False))
                waiting_before = graph_snapshot(catalog)
                self.assertEqual(rollout.advance('r'), 'waiting')
                self.assertEqual(graph_snapshot(catalog), waiting_before)


class WaveRolloutCrossProcessTests(unittest.TestCase):
    def test_withdraw_from_independent_process_then_complete(self):
        ctx = multiprocessing.get_context('spawn')
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'catalog.db'
            catalog, pilot, general, partner = build_narrative_graph(path)
            waves = (('pilot', pilot), ('general', general), ('partner', partner))
            rollout = WaveRollout(catalog, 'red')
            self.assertTrue(rollout.begin('mp', 'api', 'west', waves))
            self.assertTrue(rollout.set_allowed('mp', 'pilot', True))
            self.assertEqual(rollout.advance('mp'), 'progressed')

            queue = ctx.Queue()
            worker = ctx.Process(target=_withdraw_worker,
                                 args=(str(path), 'mp', 'pilot', queue))
            worker.start()
            worker.join(timeout=60)
            self.assertEqual(worker.exitcode, 0)
            self.assertEqual(queue.get(timeout=10), ('withdraw', True))

            # The withdrawal committed by the other process is visible here.
            before = graph_snapshot(catalog)
            self.assertEqual(rollout.advance('mp'), 'waiting')
            self.assertEqual(graph_snapshot(catalog), before)

            queue2 = ctx.Queue()
            worker2 = ctx.Process(target=_allow_worker,
                                  args=(str(path), 'mp', 'pilot', True, queue2))
            worker2.start()
            worker2.join(timeout=60)
            self.assertEqual(worker2.exitcode, 0)
            self.assertEqual(queue2.get(timeout=10), ('allow', True))

            summary = drive_sequential(
                self, rollout, catalog, 'mp',
                ('pilot', 'general', 'partner'), (pilot, general, partner))
            self.assertFalse(summary['blocked'])
            services, routes, _counts = graph_snapshot(catalog)
            self.assertEqual(services['api'], 'west')
            self.assertTrue(all(routes[p] == 'api'
                                for p in pilot + general + partner))
            self.assertFalse([n for n in services if n.startswith('_wave_tmp_')])
            self.assertEqual(WaveRollout(Catalog(path), 'red').advance('mp'),
                             'complete')

    def test_full_rollout_inside_spawned_process_with_reopen(self):
        ctx = multiprocessing.get_context('spawn')
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'catalog.db'
            catalog, w0, w1 = self._build_mp_graph(path)
            spec = (('pilot', tuple(w0)), ('general', tuple(w1)))
            queue = ctx.Queue()
            worker = ctx.Process(target=_full_driver_worker,
                                 args=(str(path), spec, queue))
            worker.start()
            worker.join(timeout=120)
            self.assertEqual(worker.exitcode, 0, 'worker crashed')
            kind, payload = queue.get(timeout=30)
            self.assertEqual(kind, 'done', payload)
            self.assertLessEqual(payload['max_diff'], MAX_BATCH_CHANGES)
            self.assertLessEqual(payload['services'], MAX_GRAPH_ITEMS)
            self.assertEqual(payload['api_target'], 'west')
            self.assertTrue(payload['all_home'])
            self.assertEqual(payload['temp_left'], [])
            self.assertEqual(payload['replay'], 'complete')
            # Parent-side reads through the real Catalog entry agree.
            self.assertEqual(catalog.resolve('red', w0[0]), 'west')
            self.assertEqual(catalog.resolve('red', w1[-1]), 'west')
            self.assertEqual(WaveRollout(Catalog(path), 'red').advance('mp-release'),
                             'complete')

    @staticmethod
    def _build_mp_graph(path):
        catalog = Catalog(path)
        w0 = tuple('/mp/pilot-%d' % i for i in range(4))
        w1 = tuple('/mp/general-%d' % i for i in range(5))
        catalog.install(Snapshot(
            'red', (('api', 'east'), ('legacy', 'east')),
            (('/keep', 'legacy'),) + tuple((p, 'api') for p in w0 + w1)))
        return catalog, w0, w1


if __name__ == '__main__':
    unittest.main(verbosity=2)
