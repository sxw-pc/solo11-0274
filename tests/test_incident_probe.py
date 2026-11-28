import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.incident_probe import audit


class IncidentAuditTest(unittest.TestCase):
    def test_signed_sources_nearest_control_and_native_change(self):
        path=Path(__file__).resolve().parents[1]/'fixtures'/'incident-alignment.json'
        with TemporaryDirectory() as directory:
            r=audit(json.loads(path.read_text(encoding='utf-8')),Path(directory))
        self.assertEqual(r['ordinary_live_check']['decision'],'independent_source_reused')
