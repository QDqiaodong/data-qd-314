import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from tenant_transfer import Catalog, Snapshot


def exercise(root):
    source = Catalog(root / 'source.db')
    source.install(Snapshot('red', (('api', 'red-backend'),), (('/ready', 'api'),)))
    source.install(Snapshot('private', (('api', 'private-backend'),), (('/ready', 'api'),)))
    target = Catalog(root / 'target.db')
    target.install(Snapshot('blue', (('api', 'blue-backend'),), (('/ready', 'api'),)))
    exported = source.capture('red')
    assert target.install(exported)
    target = Catalog(root / 'target.db')
    assert not target.install(exported)
    try:
        target.install(Snapshot('broken', (('worker', 'local'),), (('/ready', 'api'),)))
    except sqlite3.IntegrityError:
        assert target.install(Snapshot('broken', (('worker', 'local'),), ()))
    else:
        raise AssertionError('another tenant satisfied a missing reference')
    return [target.resolve(tenant, '/ready') for tenant in ('red', 'blue', 'private')]


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        assert exercise(Path(temp)) == ['red-backend', 'blue-backend', None]
        print('target_red=red-backend target_blue=blue-backend private=absent broken_link=rolled_back retry=noop')
