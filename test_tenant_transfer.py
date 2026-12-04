import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from tenant_transfer import Catalog, Conflict, Snapshot


class TransferTests(unittest.TestCase):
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
