"""Local verification of shared-backend group admission and safe drain.

Run from the project directory:

    python3 -B pool_demo.py

It builds a temporary Catalog and a separate, persistent SQLite backend
fixture (``backend_gate.SqliteGate``) and walks the three required scenarios
with real subprocesses and explicit event sync points:

  1. red's two-slot group is placed as ("west", "east"); replay is stable;
     releasing red leaves blue's one east occupancy.
  2. an independent executor is frozen inside take() after the east quota
     write committed; a second process drains east (draining), kills the
     executor, reopens and recovers -- only blue's east holding remains;
     east-only admission is then refused while mixed /e|/w lands on west;
     blue's replay keeps ("east",) until blue is released -> east retired.
  3. the same take-pause is run against west; drain reports draining; the
     frozen executor is resumed, cannot confirm the lease after the close,
     returns None and rolls its occupancy to zero; west then retires.
"""
import multiprocessing
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from backend_gate import SqliteGate, paused_admit_worker
from tenant_transfer import BackendPool, Catalog, Snapshot


def build_config(catalog):
    # red: /e and /e-alias -> east, /w -> west
    catalog.install(Snapshot(
        'red',
        (('e-service', 'east'), ('w-service', 'west')),
        (('/e', 'e-service'), ('/e-alias', 'e-service'), ('/w', 'w-service')),
    ))
    # blue has its own path onto the shared east backend.
    catalog.install(Snapshot(
        'blue',
        (('blue-service', 'east'),),
        (('/blue', 'blue-service'),),
    ))


def lease_rows(catalog_path):
    db = sqlite3.connect(str(catalog_path))
    try:
        return db.execute(
            'SELECT tenant, request_id, slot, target, token '
            'FROM _pool_leases ORDER BY tenant, request_id, slot').fetchall()
    finally:
        db.close()


def holdings_on(gate, target):
    return sorted(h for h in gate.holdings() if h[2] == target)


def run():
    ctx = multiprocessing.get_context('spawn')
    with TemporaryDirectory(prefix='pool-demo-') as temp:
        root = Path(temp)
        catalog_path = root / 'catalog.db'
        gate_path = root / 'backend-gate.db'
        print('temporary Catalog :', catalog_path)
        print('persistent gate   :', gate_path)

        catalog = Catalog(catalog_path)
        build_config(catalog)
        gate = SqliteGate(gate_path, backends={'east': 2, 'west': 1})
        pool = BackendPool(catalog, gate)
        print('seeded available  :', gate.available())

        # blue occupies one east quota before the narrative starts.
        blue_result = pool.admit('blue', 'blue-job', (('/blue',),))
        print('\n[setup] blue admit ->', blue_result)
        assert blue_result == ('east',)
        print('[setup] east usage =', gate.usage('east'),
              '| holdings =', sorted(gate.holdings()))

        # ------------------------------------------------------------ scenario 1
        print('\n=== 1) red group (("/e-alias","/w"), ("/e",)) ===')
        red_groups = (('/e-alias', '/w'), ('/e',))
        red_result = pool.admit('red', 'red-group-1', red_groups)
        print('admit result              ->', red_result)
        assert red_result == ('west', 'east'), red_result

        red_replay = pool.admit('red', 'red-group-1', red_groups)
        print('identical replay result   ->', red_replay)
        assert red_replay == red_result
        print('holdings after replay     ->', sorted(gate.holdings()))
        print('usage east/west           ->', gate.usage('east'), '/', gate.usage('west'))
        assert gate.usage('east') == 2
        assert gate.usage('west') == 1
        print('persisted lease bindings  ->', lease_rows(catalog_path))
        red_token = _token(catalog_path, 'red', 'red-group-1')
        assert ('red', 'red-group-1', 0, 'west', red_token) in lease_rows(catalog_path)
        assert ('red', 'red-group-1', 1, 'east', red_token) in lease_rows(catalog_path)

        released = pool.release('red', 'red-group-1')
        replay_release = pool.release('red', 'red-group-1')
        print('release red / replay      ->', released, '/', replay_release)
        assert released is True and replay_release is False
        print('after release usage       -> east =', gate.usage('east'),
              ' west =', gate.usage('west'))
        print('east holdings remaining   ->', holdings_on(gate, 'east'))
        assert gate.usage('east') == 1
        assert gate.usage('west') == 0
        blue_token = _token(catalog_path, 'blue', 'blue-job')
        assert (blue_token, 0, 'east') in gate.holdings()

        # ------------------------------------------------------------ scenario 2
        print('\n=== 2) frozen east take, kill, recover, drain semantics ===')
        ready_e = ctx.Event()
        resume_e = ctx.Event()
        queue_e = ctx.Queue()
        worker_e = ctx.Process(
            target=paused_admit_worker,
            args=(str(catalog_path), str(gate_path), 'red', 'east-pause-job',
                  (('/e',),), 'east', ready_e, resume_e, queue_e))
        worker_e.start()
        assert ready_e.wait(30), 'east worker never reached the paused take point'
        print('sync: east take committed and worker paused before take return')
        print('  gate holdings           ->', sorted(gate.holdings()))
        print('  usage east              ->', gate.usage('east'))
        assert gate.usage('east') == 2  # blue + frozen executor

        drain_e_first = pool.drain('east')
        drain_e_again = pool.drain('east')
        print('drain("east") now        ->', drain_e_first,
              '; repeated ->', drain_e_again)
        assert drain_e_first == 'draining'
        assert drain_e_again == 'draining'

        worker_e.terminate()
        worker_e.join(15)
        print('frozen executor killed   -> exitcode', worker_e.exitcode)
        assert not worker_e.is_alive()
        assert worker_e.exitcode != 0

        # Reopen the same pair of files in a fresh pool and recover.
        reopened = BackendPool(Catalog(catalog_path), SqliteGate(gate_path))
        recovery = reopened.recover()
        print('recover() summary         ->', recovery)
        print('holdings after recover    ->', sorted(reopened.gate.holdings()))
        print('usage east/west           ->',
              reopened.gate.usage('east'), '/', reopened.gate.usage('west'))
        assert reopened.gate.usage('east') == 1
        assert reopened.gate.usage('west') == 0
        assert holdings_on(reopened.gate, 'east') == [(blue_token, 0, 'east')]
        paused_token = _token(catalog_path, 'red', 'east-pause-job')
        assert all(tok != paused_token for tok, _s, _t in reopened.gate.holdings())

        print('available after recover   ->', reopened.gate.available(),
              '(east is closed and absent despite free physical capacity)')
        assert 'east' not in reopened.gate.available()

        east_only = reopened.admit('red', 'east-only-after-drain', (('/e',),))
        print('new east-only admit       ->', east_only)
        assert east_only is None

        mixed = reopened.admit('red', 'mixed-east-west', (('/e', '/w'),))
        print('new ("/e","/w") admit     ->', mixed)
        assert mixed == ('west',)
        assert reopened.gate.usage('west') == 1

        blue_replay = reopened.admit('blue', 'blue-job', (('/blue',),))
        print('replay blue identity      ->', blue_replay)
        assert blue_replay == ('east',)
        assert reopened.gate.usage('east') == 1  # each slot still occupies once

        assert reopened.release('blue', 'blue-job') is True
        print('release blue              -> True; east usage =',
              reopened.gate.usage('east'))
        assert reopened.gate.usage('east') == 0
        east_final = reopened.drain('east')
        print('drain("east") after blue release ->', east_final)
        assert east_final == 'retired'

        # ------------------------------------------------------------ scenario 3
        print('\n=== 3) frozen west take is resumed after close and must fail ===')
        assert reopened.release('red', 'mixed-east-west') is True
        print('released the mixed west lease; west usage =',
              reopened.gate.usage('west'))
        assert reopened.gate.usage('west') == 0

        ready_w = ctx.Event()
        resume_w = ctx.Event()
        queue_w = ctx.Queue()
        worker_w = ctx.Process(
            target=paused_admit_worker,
            args=(str(catalog_path), str(gate_path), 'red', 'west-pause-job',
                  (('/w',),), 'west', ready_w, resume_w, queue_w))
        worker_w.start()
        assert ready_w.wait(30), 'west worker never reached the paused take point'
        print('sync: west take committed and worker paused before take return')
        print('  west usage while paused ->', reopened.gate.usage('west'))
        assert reopened.gate.usage('west') == 1

        drain_w = reopened.drain('west')
        print('drain("west") while paused->', drain_w)
        assert drain_w == 'draining'

        # Explicitly release the frozen executor: it returns from take and
        # continues admission, observes the drain fence and rolls back.
        resume_w.set()
        worker_w.join(30)
        print('resumed executor exited   -> exitcode', worker_w.exitcode)
        assert worker_w.exitcode == 0
        outcome = queue_w.get(timeout=10)
        print('executor admit outcome    ->', outcome)
        assert outcome == ('admit', None), outcome

        print('west usage after rollback ->', reopened.gate.usage('west'))
        print('all holdings              ->', sorted(reopened.gate.holdings()))
        assert reopened.gate.usage('west') == 0
        assert reopened.gate.holdings() == set()
        west_final = reopened.drain('west')
        print('drain("west") final       ->', west_final)
        assert west_final == 'retired'

        print('\n=== FINAL STATE ===')
        print('available                 ->', reopened.gate.available())
        print('usage east/west           ->',
              reopened.gate.usage('east'), '/', reopened.gate.usage('west'))
        print('holdings                  ->', sorted(reopened.gate.holdings()))
        print('drain east/west           ->',
              reopened.drain('east'), '/', reopened.drain('west'))
        print('catalog request states    ->', _request_states(catalog_path))
        print('\nALL DEMONSTRATION CHECKS PASSED')


def _token(catalog_path, tenant, request_id):
    db = sqlite3.connect(str(catalog_path))
    try:
        row = db.execute(
            'SELECT token FROM _pool_requests WHERE tenant=? AND request_id=?',
            (tenant, request_id)).fetchone()
        return row[0] if row else None
    finally:
        db.close()


def _request_states(catalog_path):
    db = sqlite3.connect(str(catalog_path))
    try:
        return db.execute(
            'SELECT tenant, request_id, state, result_json FROM _pool_requests '
            'ORDER BY tenant, request_id').fetchall()
    finally:
        db.close()


if __name__ == '__main__':
    run()
