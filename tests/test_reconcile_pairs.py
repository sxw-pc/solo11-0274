import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.pair_test_probe import audit


class PairTestProbeTest(unittest.TestCase):
    def test_real_gate_variations_and_pairwise_coverage(self):
        f = json.loads(Path('fixtures/reconcile-pairs.json').read_text(encoding='utf-8-sig'))
        with TemporaryDirectory() as folder:
            audit(f, Path(folder))
