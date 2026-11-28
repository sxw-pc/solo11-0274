import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from watchcourt.snapshot_probe import probe
from watchcourt.store import replay


class SnapshotProbeTests(unittest.TestCase):
    def test_two_cuts_ship_different_exact_views(self):
        fixture = Path(__file__).resolve().parents[1] / 'fixtures' / 'snapshot-scale.json'
        data = json.loads(fixture.read_text(encoding='utf-8'))
        with TemporaryDirectory() as temp:
            db = Path(temp) / 'snapshot.sqlite'
            result = probe(db, data)
            # Bounded verification: the cache witnesses every name, and only the
            # two names crossing the sealed boundary fall back to point lookups.
            self.assertLessEqual(result['sealed']['source_rows'], 5)
            self.assertLessEqual(result['live']['source_rows'], 5)
            self.assertEqual([(r['name'], r['uid']) for r in result['sealed']['view']],
                             [('quiet', 'q'), ('spare', 'p'), ('target', 'old')])
            self.assertEqual([(r['name'], r['uid']) for r in result['live']['view']],
                             [('quiet', 'q'), ('target', 'new')])
            for receiver in ('sealed', 'live'):
                self.assertEqual(result[receiver]['execution']['decision'], 'action_executed')
            self.assertEqual(result['latest_then_cut']['finish']['decision'], 'snapshot_source_mismatch')
            self.assertEqual(result['latest_then_cut']['execution']['decision'], 'execution_blocked')
            self.assertTrue(replay(db)['verified'])
