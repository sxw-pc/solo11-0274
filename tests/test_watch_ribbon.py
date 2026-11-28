import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.ribbon_probe import audit


class RibbonProbeTest(unittest.TestCase):
    def test_native_status_and_independent_range_write_results(self):
        fixture = json.loads(Path('fixtures/watch-ribbon.json').read_text(encoding='utf-8-sig'))
        with TemporaryDirectory() as directory:
            audit(fixture, Path(directory))
