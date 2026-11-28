import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.load_surface import audit


class LoadSurfaceContractTest(unittest.TestCase):
    def test_independent_contracts_and_source_replacement(self):
        fixture = json.loads(Path('fixtures/load-surface.json').read_text())
        with TemporaryDirectory() as directory:
            audit(fixture, Path(directory))
