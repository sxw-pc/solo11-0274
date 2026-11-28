import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.gauge_probe import audit


class GaugeAuditTest(unittest.TestCase):
    def test_authorized_cold_reads_and_actual_wrong_tape(self):
        path=Path(__file__).resolve().parents[1]/'fixtures'/'gauge-sums.json'
        with TemporaryDirectory() as directory:
            r=audit(json.loads(path.read_text(encoding='utf-8')), Path(directory))
        self.assertEqual(r['changed_source']['decision'],'shared_head_mismatch')
