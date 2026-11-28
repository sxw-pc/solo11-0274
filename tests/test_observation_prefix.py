import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.observation_prefix_probe import audit


class ObservationPrefixTest(unittest.TestCase):
    def test_primary_name_is_not_a_complete_conflict_witness(self):
        f=json.loads(Path('fixtures/observation-prefix.json').read_text(encoding='utf-8-sig'))
        with TemporaryDirectory() as directory:
            audit(f,Path(directory))
