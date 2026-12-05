"""End-to-end demonstration of a live tenant migration between two SQLite files.

Run with: python3 -B live_demo.py

It prints real return values for the three recovery-critical moments:
  1. copying that has not caught up yet (advance returns partial progress);
  2. an operator process dying in the commit callback and a new process
     reopening the databases and resuming;
  3. the serving side flipping from source to target.
"""
import multiprocessing
from pathlib import Path
from tempfile import TemporaryDirectory

from tenant_transfer import Catalog, LiveTransfer, Snapshot


def build_source(catalog):
    catalog.install(Snapshot(
        'red',
        (('api', 'api-target'), ('old', 'old-target'),
         ('svc2', 'svc2-target'), ('svc3', 'svc3-target'),
         ('svc4', 'svc4-target'), ('svc5', 'svc5-target'),
         ('svc6', 'svc6-target')),
        (('/live', 'api'), ('/old', 'old'), ('/api', 'api'),
         ('/r2', 'svc2'), ('/r3', 'svc3'), ('/r4', 'svc4')),
    ))


def exit_when_revision_ready(source_path, target_path, wanted):
    transfer = LiveTransfer(
        Catalog(source_path), Catalog(target_path), 'red',
        on_commit=lambda op, rev: (_ for _ in ()).throw(SystemExit(0))
        if op == 'advance' and rev == wanted else None)
    for _ in range(1000):
        transfer.advance(8)


def exit_after_switch(source_path, target_path):
    transfer = LiveTransfer(
        Catalog(source_path), Catalog(target_path), 'red',
        on_commit=lambda op, rev: (_ for _ in ()).throw(SystemExit(0))
        if op == 'switch' else None)
    transfer.switch()


def main():
    ctx = multiprocessing.get_context('spawn')
    with TemporaryDirectory() as temp:
        temp = Path(temp)
        source_path, target_path = temp / 'source.db', temp / 'target.db'
        source, target = Catalog(source_path), Catalog(target_path)
        build_source(source)
        target.install(Snapshot('blue', (('api', 'blue-backend'),), (('/ready', 'api'),)))

        transfer = LiveTransfer(source, target, 'red')
        transfer.begin()

        print('1) partial copy that has not caught up:')
        print('   advance(4) ->', transfer.advance(4))

        revision = transfer.apply(
            0,
            services=[('new', 'new-target'), ('old', None), ('api', 'api-v2')],
            routes=[('/live', 'new'), ('/old', None)],
        )
        print('   source accepted revision', revision)

        worker = ctx.Process(target=exit_when_revision_ready,
                            args=(str(source_path), str(target_path), 1))
        worker.start()
        worker.join(30)
        print('   operator process exit code inside advance callback:', worker.exitcode)

        print('2) a fresh process reopens the files and resumes:')
        reopened = LiveTransfer(Catalog(source_path), Catalog(target_path), 'red')
        print('   resolve(/live) ->', reopened.resolve('/live'))
        print('   resolve(/old)  ->', reopened.resolve('/old'))

        reopened.apply(1, services=[('new', 'new-v2')])
        print('   switch while target is behind ->', reopened.switch())
        while reopened.advance(64)['processed']:
            pass
        print('   idle advance after catch-up    ->', reopened.advance(64))

        worker = ctx.Process(target=exit_after_switch,
                            args=(str(source_path), str(target_path)))
        worker.start()
        worker.join(30)
        print('   operator process exit code inside switch callback:', worker.exitcode)

        print('3) independently reopened process observes the side change:')
        service = LiveTransfer(Catalog(source_path), Catalog(target_path), 'red')
        print('   resolve(/live) ->', service.resolve('/live'))
        print('   resolve(/old)  ->', service.resolve('/old'))
        print('   repeat switch  ->', service.switch())
        print('   post-switch apply at revision 2 ->',
              service.apply(2, services=[('api', 'api-v3')]))
        print('   target resolve(/api) ->', target.resolve('red', '/api'))
        print('   source resolve(/api) ->', source.resolve('red', '/api'))
        print('   unrelated blue tenant ->', target.resolve('blue', '/ready'))


if __name__ == '__main__':
    main()
