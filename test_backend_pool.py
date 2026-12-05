"""Tests for BackendPool: group admission, identity state machine, drain and
crash recovery.  The cross-process narrative tests reuse the persistent
SQLite gate fixture and the paused worker from backend_gate.
"""
import multiprocessing
import random
import sqlite3
import sys
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

import pool_demo  # noqa: E402
from backend_gate import SqliteGate, paused_admit_worker  # noqa: E402
from tenant_transfer import (  # noqa: E402
    MAX_ACTIVE_WORK_IDENTITIES,
    MAX_WORK_IDENTITIES,
    BackendPool,
    Catalog,
    Conflict,
    Snapshot,
)


def build_standard_config(catalog):
    """red: /e and /e-alias -> east, /w -> west; blue: /blue -> east."""
    catalog.install(Snapshot(
        'red',
        (('e-service', 'east'), ('w-service', 'west')),
        (('/e', 'e-service'), ('/e-alias', 'e-service'), ('/w', 'w-service')),
    ))
    catalog.install(Snapshot(
        'blue',
        (('blue-service', 'east'),),
        (('/blue', 'blue-service'),),
    ))


def make_world(temp, gate_backends=None, config=True):
    root = Path(temp)
    catalog_path = root / 'catalog.db'
    gate_path = root / 'gate.db'
    catalog = Catalog(catalog_path)
    if config:
        build_standard_config(catalog)
    gate = SqliteGate(gate_path, backends=gate_backends or {'east': 2, 'west': 1})
    pool = BackendPool(catalog, gate)
    return root, catalog_path, gate_path, catalog, gate, pool


class FakeGate:
    """In-memory gate protocol double with a threading lock and hook."""

    def __init__(self, backends):
        self._lock = threading.RLock()
        self.capacity = dict(backends)
        self.closed = set()
        self.holdings_set = set()
        self.take_hook = None

    def available(self):
        with self._lock:
            return {
                target: self.capacity[target]
                - sum(1 for h in self.holdings_set if h[2] == target)
                for target in self.capacity
                if target not in self.closed
            }

    def usage(self, target):
        with self._lock:
            return sum(1 for h in self.holdings_set if h[2] == target)

    def holdings(self):
        with self._lock:
            return set(self.holdings_set)

    def take(self, token, slot, target):
        with self._lock:
            if target not in self.capacity or target in self.closed:
                return False
            for tok, sl, tg in self.holdings_set:
                if tok == token and sl == slot:
                    return True if tg == target else False
            used = sum(1 for h in self.holdings_set if h[2] == target)
            if used >= self.capacity[target]:
                return False
            self.holdings_set.add((token, slot, target))
        if self.take_hook is not None:
            self.take_hook(token, slot, target)
        return True

    def drop(self, token, slot, target):
        with self._lock:
            self.holdings_set.discard((token, slot, target))

    def close(self, target):
        with self._lock:
            self.closed.add(target)


def make_fake_pool(temp, backends, config_builder=build_standard_config):
    catalog = Catalog(Path(temp) / 'catalog.db')
    config_builder(catalog)
    gate = FakeGate(backends)
    return BackendPool(catalog, gate), catalog, gate


class AssignmentSolverTests(unittest.TestCase):
    def test_required_narrative_assignment_with_fake_gate(self):
        with TemporaryDirectory() as temp:
            pool, _cat, gate = make_fake_pool(temp, {'east': 2, 'west': 1})
            self.assertEqual(pool.admit('blue', 'blue-job', (('/blue',),)), ('east',))
            result = pool.admit('red', 'red-1', (('/e-alias', '/w'), ('/e',)))
            self.assertEqual(result, ('west', 'east'))
            self.assertEqual(gate.usage('east'), 2)
            self.assertEqual(gate.usage('west'), 1)

    def test_capacity_expansion_counts_slots_on_same_target(self):
        solve = BackendPool._solve_assignment
        self.assertEqual(solve((('a',), ('a',)), {'a': 2}), ('a', 'a'))
        self.assertIsNone(solve((('a',), ('a',), ('a',)), {'a': 2}))
        self.assertIsNone(solve((('a',),), {'a': 0}))
        self.assertEqual(solve((('a', 'b'),), {'a': 0, 'b': 1}), ('b',))

    def test_solver_matches_exhaustive_feasibility(self):
        rng = random.Random(20261205)
        solve = BackendPool._solve_assignment
        for _ in range(2000):
            n_slots = rng.randint(1, 6)
            n_targets = rng.randint(1, 5)
            target_names = ['t%d' % i for i in range(n_targets)]
            options = []
            for _ in range(n_slots):
                k = rng.randint(1, min(4, n_targets))
                options.append(tuple(rng.sample(target_names, k)))
            available = {t: rng.randint(0, 4) for t in target_names}

            plan = solve(tuple(options), available)

            # Exhaustive ground truth: every slot picks one candidate and the
            # per-target counts stay within available quota.
            feasible = [False]

            def search(slot, counts):
                if slot == n_slots:
                    feasible[0] = True
                    return
                for target in options[slot]:
                    if counts[target] < available[target]:
                        counts[target] += 1
                        search(slot + 1, counts)
                        counts[target] -= 1
                        if feasible[0]:
                            return

            search(0, {t: 0 for t in target_names})
            if feasible[0]:
                self.assertIsNotNone(plan, options)
                counts = {t: 0 for t in target_names}
                for target in plan:
                    counts[target] += 1
                for target, count in counts.items():
                    self.assertLessEqual(count, available[target])
                # Every returned slot target must be a candidate of that slot.
                for slot, target in enumerate(plan):
                    self.assertIn(target, options[slot])
            else:
                self.assertIsNone(plan, (options, available, plan))


class IdentityLifecycleTests(unittest.TestCase):
    def test_replay_returns_original_result_without_new_occupancy(self):
        with TemporaryDirectory() as temp:
            pool, _cat, gate = make_fake_pool(temp, {'east': 2, 'west': 1})
            # blue holds one east quota, forcing the narrative placement.
            self.assertEqual(pool.admit('blue', 'blue-job', (('/blue',),)), ('east',))
            groups = (('/e-alias', '/w'), ('/e',))
            first = pool.admit('red', 'job-1', groups)
            self.assertEqual(first, ('west', 'east'))
            holdings_after_first = set(gate.holdings())
            for _ in range(3):
                self.assertEqual(pool.admit('red', 'job-1', groups), first)
            self.assertEqual(gate.holdings(), holdings_after_first)
            self.assertEqual(gate.usage('east'), 2)
            self.assertEqual(gate.usage('west'), 1)

    def test_same_identity_different_groups_conflicts(self):
        with TemporaryDirectory() as temp:
            pool, _cat, _gate = make_fake_pool(temp, {'east': 2, 'west': 1})
            self.assertEqual(pool.admit('red', 'job-1', (('/e',),)), ('east',))
            with self.assertRaises(Conflict):
                pool.admit('red', 'job-1', (('/w',),))
            with self.assertRaises(Conflict):
                pool.admit('red', 'job-1', (('/e', '/w'),))

    def test_release_semantics_and_terminal_identity(self):
        with TemporaryDirectory() as temp:
            pool, _cat, gate = make_fake_pool(temp, {'east': 2, 'west': 1})
            self.assertFalse(pool.release('red', 'never-existed'))
            self.assertEqual(pool.admit('red', 'job-1', (('/e',),)), ('east',))
            self.assertTrue(pool.release('red', 'job-1'))
            self.assertFalse(pool.release('red', 'job-1'))
            self.assertEqual(gate.holdings(), set())
            with self.assertRaises(Conflict):
                pool.admit('red', 'job-1', (('/e',),))

    def test_never_leased_identity_retries_with_same_params(self):
        with TemporaryDirectory() as temp:
            config = lambda c: c.install(  # noqa: E731
                Snapshot('t', (('s', 'a'),), (('/p', 's'),)))
            pool, _cat, gate = make_fake_pool(temp, {'a': 1}, config_builder=config)
            # Capacity zero makes the first attempt structurally impossible.
            gate.capacity['a'] = 0
            self.assertIsNone(pool.admit('t', 'retry-me', (('/p',),)))
            self.assertEqual(gate.holdings(), set())
            gate.capacity['a'] = 1
            self.assertEqual(pool.admit('t', 'retry-me', (('/p',),)), ('a',))
            self.assertTrue(pool.release('t', 'retry-me'))

    def test_concurrent_reentry_of_same_identity_conflicts(self):
        with TemporaryDirectory() as temp:
            pool, _cat, gate = make_fake_pool(temp, {'east': 2})
            entered = threading.Event()
            resume = threading.Event()

            def hook(token, slot, target):
                entered.set()
                self.assertTrue(resume.wait(15))

            gate.take_hook = hook
            outcome = {}

            def worker():
                outcome['result'] = pool.admit('red', 'shared-job', (('/e',),))

            thread = threading.Thread(target=worker)
            thread.start()
            self.assertTrue(entered.wait(15))
            # The first call is still inside take / the processing window.
            with self.assertRaises(Conflict):
                pool.admit('red', 'shared-job', (('/e',),))
            resume.set()
            thread.join(15)
            self.assertFalse(thread.is_alive())
            self.assertEqual(outcome['result'], ('east',))

    def test_tenant_missing_is_keyerror(self):
        with TemporaryDirectory() as temp:
            pool, _cat, _gate = make_fake_pool(temp, {'east': 2})
            with self.assertRaises(KeyError):
                pool.admit('ghost', 'r', (('/e',),))

    def test_input_validation(self):
        with TemporaryDirectory() as temp:
            pool, _cat, _gate = make_fake_pool(temp, {'east': 2})
            good = (('/e',),)
            bad_calls = [
                ('', 'r', good),
                ('x' * 257, 'r', good),
                ('red', '', good),
                ('red', None, good),
                ('red', 'r', []),
                ('red', 'r', ()),
                ('red', 'r', tuple((('/e',),) for _ in range(17))),
                ('red', 'r', ((),)),
                ('red', 'r', (tuple('/e' for _ in range(9)),)),
                ('red', 'r', (('',),)),
                ('red', 'r', (('x' * 257,),)),
                ('red', 'r', ((123,),)),
                ('red', 'r', (['/e'],)),
            ]
            for args in bad_calls:
                with self.subTest(args=args[:2]):
                    with self.assertRaises(ValueError):
                        pool.admit(*args)
            # Boundary-length texts are accepted by validation.
            self.assertEqual(
                BackendPool._validate_identity('x' * 256, 'y' * 256), None)
            normalized = BackendPool._validate_groups((('p' * 256,),))
            self.assertEqual(normalized, (('p' * 256,),))
            with self.assertRaises(ValueError):
                BackendPool._validate_groups((('p' * 257,),))
            with self.assertRaises(ValueError):
                BackendPool(Catalog(Path(temp) / 'c.db'), object())

    def test_identity_total_cap_512_preserves_replays_and_release(self):
        with TemporaryDirectory() as temp:
            pool, _cat, gate = make_fake_pool(
                temp, {'a': 4},
                config_builder=lambda c: c.install(
                    Snapshot('t', (('s', 'a'),), (('/p', 's'),))))
            self.assertEqual(pool.admit('t', 'leased-0', (('/p',),)), ('a',))
            # 511 never-allocated identities (missing path) -> 512 total rows.
            for i in range(MAX_WORK_IDENTITIES - 1):
                self.assertIsNone(pool.admit('t', 'ghost-%d' % i, (('/missing',),)))
            with self.assertRaises(Conflict):
                pool.admit('t', 'overflow', (('/missing',),))
            # Accepted replay and release still work at the cap.
            self.assertEqual(pool.admit('t', 'leased-0', (('/p',),)), ('a',))
            self.assertTrue(pool.release('t', 'leased-0'))
            self.assertFalse(pool.release('t', 'ghost-0'))
            self.assertEqual(gate.holdings(), set())

    def test_active_identity_cap_128(self):
        with TemporaryDirectory() as temp:
            pool, _cat, gate = make_fake_pool(
                temp, {'big': 128},
                config_builder=lambda c: c.install(
                    Snapshot('t', (('s', 'big'),), (('/p', 's'),))))
            for i in range(MAX_ACTIVE_WORK_IDENTITIES):
                self.assertEqual(pool.admit('t', 'w-%d' % i, (('/p',),)), ('big',))
            self.assertEqual(len(gate.holdings()), MAX_ACTIVE_WORK_IDENTITIES)
            with self.assertRaises(Conflict):
                pool.admit('t', 'w-overflow', (('/p',),))
            # Replay does not add occupancy.
            self.assertEqual(pool.admit('t', 'w-0', (('/p',),)), ('big',))
            self.assertEqual(len(gate.holdings()), MAX_ACTIVE_WORK_IDENTITIES)
            # Releasing frees an active slot for a new identity.
            self.assertTrue(pool.release('t', 'w-0'))
            self.assertEqual(pool.admit('t', 'w-new', (('/p',),)), ('big',))
            self.assertEqual(len(gate.holdings()), MAX_ACTIVE_WORK_IDENTITIES)


class ResolutionEdgeTests(unittest.TestCase):
    @staticmethod
    def _extended_config(catalog):
        # Same standard graph plus a path resolving to a target the gate does
        # not manage as a physical backend.
        catalog.install(Snapshot(
            'red',
            (('e-service', 'east'), ('w-service', 'west'), ('ghost', 'virtual')),
            (('/e', 'e-service'), ('/e-alias', 'e-service'),
             ('/w', 'w-service'), ('/ghost', 'ghost')),
        ))

    def test_missing_paths_and_unmanaged_targets_are_skipped(self):
        with TemporaryDirectory() as temp:
            pool, _cat, gate = make_fake_pool(
                temp, {'east': 2, 'west': 1},
                config_builder=self._extended_config)
            self.assertIsNone(pool.admit('red', 'ghost-only', (('/ghost',),)))
            self.assertIsNone(pool.admit('red', 'missing-only', (('/nope',),)))
            self.assertEqual(gate.holdings(), set())
            # One slot with two paths aliasing the same target yields one hold.
            result = pool.admit('red', 'alias-dedupe', (('/e', '/e-alias'),))
            self.assertEqual(result, ('east',))
            self.assertEqual(len(gate.holdings()), 1)
            self.assertEqual(gate.usage('east'), 1)

    def test_paths_are_tenant_scoped(self):
        with TemporaryDirectory() as temp:
            catalog = Catalog(Path(temp) / 'catalog.db')
            build_standard_config(catalog)
            gate = FakeGate({'east': 2, 'west': 1})
            pool = BackendPool(catalog, gate)
            # blue's /blue resolves east; red has no /blue path.
            self.assertIsNone(pool.admit('red', 'cross-tenant', (('/blue',),)))
            self.assertEqual(pool.admit('blue', 'blue-job', (('/blue',),)), ('east',))


class DrainOverlapStressTests(unittest.TestCase):
    def test_threaded_admits_overlap_drain_leave_no_leak(self):
        with TemporaryDirectory() as temp:
            pool, _cat, gate = make_fake_pool(
                temp, {'east': 16},
                config_builder=lambda c: c.install(
                    Snapshot('t', (('s', 'east'),), (('/p', 's'),))))
            outcomes = {}
            errors = []

            def admit_worker(index):
                try:
                    outcomes[index] = pool.admit('t', 'job-%03d' % index, (('/p',),))
                except Conflict as exc:
                    outcomes[index] = Conflict(exc)
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

            threads = [threading.Thread(target=admit_worker, args=(i,))
                       for i in range(16)]
            for thread in threads:
                thread.start()
            drain_result = pool.drain('east')  # overlaps the running admits
            for thread in threads:
                thread.join(30)
            self.assertFalse(errors)
            self.assertFalse(any(t.is_alive() for t in threads))
            self.assertIn(drain_result, ('draining', 'retired'))

            leased = [i for i, value in outcomes.items() if isinstance(value, tuple)]
            for i in leased:
                self.assertEqual(outcomes[i], ('east',))
                self.assertTrue(pool.release('t', 'job-%03d' % i))
            # Every confirmed lease is released; the closed backend retires.
            self.assertEqual(gate.holdings(), set())
            self.assertEqual(pool.drain('east'), 'retired')
            with pool.catalog._connect() as db:
                stuck = db.execute(
                    "SELECT COUNT(*) FROM _pool_requests WHERE state='trying'").fetchone()[0]
            self.assertEqual(stuck, 0)


class DrainAndRecoveryTests(unittest.TestCase):
    def test_drain_states_and_confirmed_lease_survives_close(self):
        with TemporaryDirectory() as temp:
            _root, cp, gp, catalog, gate, pool = make_world(temp)
            self.assertEqual(pool.admit('blue', 'blue-job', (('/blue',),)), ('east',))
            self.assertEqual(pool.drain('east'), 'draining')
            self.assertEqual(pool.drain('east'), 'draining')
            # Closed east is absent from availability even with free capacity.
            self.assertNotIn('east', gate.available())
            self.assertIsNone(pool.admit('red', 'east-only', (('/e',),)))
            # The confirmed blue lease replays and keeps its single holding.
            self.assertEqual(pool.admit('blue', 'blue-job', (('/blue',),)), ('east',))
            self.assertEqual(gate.usage('east'), 1)
            self.assertTrue(pool.release('blue', 'blue-job'))
            self.assertEqual(pool.drain('east'), 'retired')
            self.assertEqual(pool.drain('east'), 'retired')
            with self.assertRaises(KeyError):
                pool.drain('ghost-backend')
            with self.assertRaises(ValueError):
                pool.drain('')

    def test_recover_releases_orphan_attempt_and_continues_release(self):
        with TemporaryDirectory() as temp:
            _root, cp, gp, catalog, gate, pool = make_world(temp)
            blue = pool.admit('blue', 'blue-job', (('/blue',),))
            self.assertEqual(blue, ('east',))
            red_west = pool.admit('red', 'west-job', (('/w',),))
            self.assertEqual(red_west, ('west',))
            blue_token = self._token(cp, 'blue', 'blue-job')
            west_token = self._token(cp, 'red', 'west-job')

            # Simulate an executor that committed an east take but died before
            # the lease became persistent: a trying row + stray gate holding.
            self.assertTrue(gate.take('bp-orphan-east', 0, 'east'))
            with catalog._connect(write=True) as db:
                db.execute(
                    'INSERT INTO _pool_requests '
                    '(tenant, request_id, groups_json, state, token, attempt, result_json) '
                    'VALUES (?,?,?,?,?,?,NULL)',
                    ('red', 'crashed-east', '[]', 'trying', 'bp-orphan-east', 1))
                # Simulate a release whose intent committed but whose drops did
                # not finish: row is 'releasing', lease binding and holding stay.
                db.execute(
                    "UPDATE _pool_requests SET state='releasing' "
                    "WHERE tenant='red' AND request_id='west-job'")

            summary = pool.recover()
            self.assertEqual(summary['orphan_attempts'], 1)
            self.assertEqual(summary['continued_releases'], 1)
            self.assertGreaterEqual(summary['dropped_holdings'], 2)
            self.assertEqual(gate.holdings(), {(blue_token, 0, 'east')})
            self.assertEqual(gate.usage('east'), 1)
            self.assertEqual(gate.usage('west'), 0)

            with catalog._connect() as db:
                states = dict(db.execute(
                    'SELECT request_id, state FROM _pool_requests '
                    "WHERE tenant IN ('red','blue')").fetchall())
            self.assertEqual(states['crashed-east'], 'open')
            self.assertEqual(states['west-job'], 'released')
            # Recovery is repeatable and now a no-op.
            again = pool.recover()
            self.assertEqual(again, {
                'closed_drains': 0, 'orphan_attempts': 0,
                'continued_releases': 0, 'dropped_holdings': 0})
            # The confirmed blue lease is untouched and still releasable.
            self.assertTrue(pool.release('blue', 'blue-job'))
            self.assertEqual(gate.holdings(), set())

    def test_release_continues_from_releasing_state(self):
        with TemporaryDirectory() as temp:
            _root, cp, gp, catalog, gate, pool = make_world(temp)
            self.assertEqual(pool.admit('red', 'job', (('/w',),)), ('west',))
            with catalog._connect(write=True) as db:
                db.execute(
                    "UPDATE _pool_requests SET state='releasing' "
                    "WHERE tenant='red' AND request_id='job'")
            self.assertTrue(pool.release('red', 'job'))
            self.assertFalse(pool.release('red', 'job'))
            self.assertEqual(gate.holdings(), set())

    @staticmethod
    def _token(catalog_path, tenant, request_id):
        db = sqlite3.connect(str(catalog_path))
        try:
            row = db.execute(
                'SELECT token FROM _pool_requests WHERE tenant=? AND request_id=?',
                (tenant, request_id)).fetchone()
            return row[0]
        finally:
            db.close()


class ConcurrencyTests(unittest.TestCase):
    def test_many_threads_never_oversubscribe_and_all_clean_up(self):
        with TemporaryDirectory() as temp:
            pool, _cat, gate = make_fake_pool(
                temp, {'east': 4, 'west': 2},
                config_builder=lambda c: c.install(Snapshot(
                    'red',
                    (('e', 'east'), ('w', 'west')),
                    (('/e', 'e'), ('/w', 'w')))))
            errors = []
            results = {}

            def worker(index):
                try:
                    results[index] = pool.admit(
                        'red', 'worker-%02d' % index, (('/e', '/w'),))
                except Conflict as exc:
                    results[index] = Conflict(exc)
                except Exception as exc:  # pragma: no cover - failure reporting
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(24)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(30)
            self.assertFalse(errors)
            self.assertTrue(all(not t.is_alive() for t in threads))

            # The gate itself is the hard quota authority.
            self.assertLessEqual(gate.usage('east'), 4)
            self.assertLessEqual(gate.usage('west'), 2)
            leased = [i for i, value in results.items() if isinstance(value, tuple)]
            for i in leased:
                self.assertIn(results[i], (('east',), ('west',)))
                self.assertTrue(pool.release('red', 'worker-%02d' % i))
            self.assertEqual(gate.holdings(), set())
            # Every non-leased identity is either a clean None or a Conflict
            # retry invitation; no identity is left in a processing state.
            with pool.catalog._connect() as db:
                stuck = db.execute(
                    "SELECT COUNT(*) FROM _pool_requests WHERE state='trying'").fetchone()[0]
            self.assertEqual(stuck, 0)


class CrossProcessNarrativeTests(unittest.TestCase):
    def _start_paused(self, ctx, root, tenant, request_id, groups, target):
        ready = ctx.Event()
        resume = ctx.Event()
        queue = ctx.Queue()
        process = ctx.Process(
            target=paused_admit_worker,
            args=(str(root / 'catalog.db'), str(root / 'gate.db'),
                  tenant, request_id, groups, target, ready, resume, queue))
        process.start()
        self.assertTrue(ready.wait(30), 'paused worker never reached take sync point')
        return process, ready, resume, queue

    def test_east_pause_kill_recover_and_drain_semantics(self):
        ctx = multiprocessing.get_context('spawn')
        with TemporaryDirectory() as temp:
            root, cp, gp, catalog, gate, pool = make_world(temp)
            self.assertEqual(pool.admit('blue', 'blue-job', (('/blue',),)), ('east',))

            worker, _ready, _resume, _queue = self._start_paused(
                ctx, root, 'red', 'east-pause', (('/e',),), 'east')
            self.assertEqual(gate.usage('east'), 2)
            self.assertEqual(pool.drain('east'), 'draining')

            worker.terminate()
            worker.join(15)
            self.assertFalse(worker.is_alive())
            self.assertNotEqual(worker.exitcode, 0)
            # Note: do not signal ``resume`` here: the killed worker was blocked
            # inside Event.wait(); touching that shared condition from the
            # parent after the kill is a harness-only deadlock risk.

            reopened = BackendPool(Catalog(cp), SqliteGate(gp))
            summary = reopened.recover()
            self.assertEqual(summary['orphan_attempts'], 1)
            self.assertEqual(reopened.gate.usage('east'), 1)
            blue_token = DrainAndRecoveryTests._token(cp, 'blue', 'blue-job')
            self.assertEqual(reopened.gate.holdings(), {(blue_token, 0, 'east')})

            self.assertNotIn('east', reopened.gate.available())
            self.assertIsNone(reopened.admit('red', 'east-only', (('/e',),)))
            self.assertEqual(
                reopened.admit('red', 'mixed', (('/e', '/w'),)), ('west',))
            self.assertEqual(
                reopened.admit('blue', 'blue-job', (('/blue',),)), ('east',))
            self.assertTrue(reopened.release('blue', 'blue-job'))
            self.assertEqual(reopened.drain('east'), 'retired')

    def test_west_pause_resume_rolls_back_after_close(self):
        ctx = multiprocessing.get_context('spawn')
        with TemporaryDirectory() as temp:
            root, cp, gp, catalog, gate, pool = make_world(temp)
            worker, _ready, resume, queue = self._start_paused(
                ctx, root, 'red', 'west-pause', (('/w',),), 'west')
            self.assertEqual(gate.usage('west'), 1)
            self.assertEqual(pool.drain('west'), 'draining')

            resume.set()  # explicit continuation after the drain result is observed
            worker.join(30)
            self.assertEqual(worker.exitcode, 0)
            outcome = queue.get(timeout=10)
            self.assertEqual(outcome, ('admit', None))
            self.assertEqual(gate.usage('west'), 0)
            self.assertEqual(gate.holdings(), set())
            self.assertEqual(pool.drain('west'), 'retired')

    def test_required_three_scenario_demo_script(self):
        # The exact operator-facing verification script must pass end to end.
        pool_demo.run()

    def test_killed_attempt_recover_then_same_identity_retries(self):
        ctx = multiprocessing.get_context('spawn')
        with TemporaryDirectory() as temp:
            root, cp, gp, catalog, gate, pool = make_world(temp)
            self.assertEqual(pool.admit('blue', 'blue-job', (('/blue',),)), ('east',))

            worker, _ready, _resume, _queue = self._start_paused(
                ctx, root, 'red', 'west-crash', (('/w',),), 'west')
            self.assertEqual(gate.usage('west'), 1)
            worker.terminate()
            worker.join(15)
            self.assertNotEqual(worker.exitcode, 0)

            # Reopen the pair of files in a fresh process view and recover.
            reopened = BackendPool(Catalog(cp), SqliteGate(gp))
            summary = reopened.recover()
            self.assertEqual(summary['orphan_attempts'], 1)
            self.assertEqual(reopened.gate.usage('west'), 0)
            # The same work identity with the original parameters retries.
            self.assertEqual(
                reopened.admit('red', 'west-crash', (('/w',),)), ('west',))
            self.assertEqual(reopened.gate.usage('west'), 1)
            # The retried lease is now the persistent result for replays.
            self.assertEqual(
                reopened.admit('red', 'west-crash', (('/w',),)), ('west',))
            self.assertTrue(reopened.release('red', 'west-crash'))
            self.assertEqual(reopened.gate.usage('west'), 0)
            # Blue's confirmed east occupancy survived recovery untouched.
            self.assertEqual(reopened.gate.usage('east'), 1)
            self.assertTrue(reopened.release('blue', 'blue-job'))
            self.assertEqual(reopened.drain('west'), 'retired')
            self.assertEqual(reopened.drain('east'), 'retired')


if __name__ == '__main__':
    unittest.main(verbosity=2)
