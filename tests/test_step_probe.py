import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.step_probe import observe


class StepProbeTests(unittest.TestCase):
    def test_prefilled_tickets_write_different_real_source_and_mirror(self):
        fixture = Path(__file__).resolve().parents[1] / 'fixtures' / 'step-correction.json'
        with TemporaryDirectory() as temp:
            result = observe(json.loads(fixture.read_text(encoding='utf-8')), Path(temp))
        self.assertEqual(result['plant']['levels'], {'a': 12, 'b': 0, 'c': 4, 'd': 3})
        self.assertEqual(result['reserve']['levels'], {'a': 12, 'b': 2, 'c': 2, 'd': 3})
        self.assertEqual(result['reserve-larger']['levels'], {'a': 12, 'b': 0, 'c': 3, 'd': 4})
        self.assertEqual(result['plant']['mirror']['version'], 5)
        self.assertEqual(result['local-greedy']['decision'], 'wrong_reserve')
        self.assertEqual(result['replaced']['decision'], 'wrong_panel')
        self.assertTrue(all(case['replay']['verified'] for case in result.values()))
