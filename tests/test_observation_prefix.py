import json
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.observation_prefix import (audit, primary_grouping, publish,
                                           semantic_prefix, strict_prefix)
from watchcourt.observation_prefix_probe import audit as probe_audit

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = json.loads((ROOT/'fixtures'/'observation-prefix.json').read_text(encoding='utf-8-sig'))
REVISED = {'y': {'reads': ['B']}}


def traces(fixture, revised=None):
    def build(route):
        order = []
        for ident in fixture[route]:
            action = dict(fixture['actions'][ident], ident=ident)
            if revised and ident in revised:
                action.update(revised[ident])
            order.append(action)
        return order
    return build('left'), build('right')


LONG = {
    'left': ['p', 'q', 'r', 's', 't', 'm', 'n'],
    'right': ['s', 'p', 'q', 'r', 't', 'n', 'm'],
    'actions': {
        'p': {'primary': 'seed-p', 'reads': [], 'writes': {'k1': 1}},
        'q': {'primary': 'fold-q', 'reads': ['k1', 'k1'], 'writes': {'k2': 2}},
        'r': {'primary': 'read-r', 'reads': ['k2'], 'writes': {}},
        's': {'primary': 'seed-s', 'reads': [], 'writes': {'k3': 3}},
        't': {'primary': 'read-t', 'reads': ['k3', 'k2'], 'writes': {}},
        'm': {'primary': 'set-m', 'reads': [], 'writes': {'K': 7}},
        'n': {'primary': 'read-n', 'reads': ['K'], 'writes': {}},
    },
}


class ContractDeliveryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = TemporaryDirectory()
        cls.folder = Path(cls.tmp.name)
        cls.results = audit(FIXTURE, cls.folder)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def catalog_idents(self, label):
        return [row['ident'] for row in self.results[label]['cold']['catalog']]

    def test_strict_empty_and_semantic_trio_delivered(self):
        strict = self.results['strict']
        self.assertEqual(strict['decision'], 'prefix_published')
        self.assertEqual(strict['attempted'], [])
        self.assertEqual(strict['cold']['catalog'], [])
        self.assertEqual(strict['cold']['outcome'][0]['decision'], 'prefix_published')
        semantic = self.results['semantic']
        self.assertEqual(semantic['decision'], 'prefix_published')
        self.assertEqual(self.catalog_idents('semantic'), ['a', 'b', 'z'])
        z = semantic['cold']['catalog'][2]
        self.assertEqual(z['reads'], ['alpha', 'bravo'])
        self.assertEqual(z['observed'], [4, 5])
        self.assertEqual(z['sources'], {'left': ['source-z', 'delivered-z'],
                                        'right': ['source-z', 'delivered-z']})
        self.assertEqual(semantic['excluded'], {'x': 'depends_on_excluded:y', 'y': 'read_mismatch'})

    def test_cross_primary_hidden_dependency_is_caught(self):
        left, right = traces(FIXTURE)
        self.assertNotEqual(FIXTURE['actions']['x']['primary'], FIXTURE['actions']['y']['primary'])
        program, reads, excluded = semantic_prefix(left, right)
        self.assertEqual(program, ['a', 'b', 'z'])
        self.assertEqual(reads, {'a': [], 'b': [], 'z': [4, 5]})
        self.assertEqual(excluded['y'], 'read_mismatch')
        self.assertEqual(excluded['x'], 'depends_on_excluded:y')
        self.assertEqual(primary_grouping(left, right), ['a', 'b', 'x', 'y', 'z'])

    def test_ordinary_diagnostic_writes_five_but_cabinet_rejects_it(self):
        diagnostic = self.results['ordinary-diagnostic']
        self.assertEqual(diagnostic['decision'], 'prefix_published')
        self.assertEqual(self.catalog_idents('ordinary-diagnostic'), ['a', 'b', 'x', 'y', 'z'])
        applied = self.results['ordinary-applied']
        self.assertEqual(applied['decision'], 'observed_state_mismatch')
        self.assertEqual(applied['attempted'], ['a', 'b', 'x', 'y', 'z'])
        self.assertEqual(applied['left_reads']['y'], [9])
        self.assertEqual(applied['right_reads']['y'], [0])

    def test_rejection_leaves_no_partial_catalog(self):
        applied = self.results['ordinary-applied']
        self.assertEqual(applied['cold']['catalog'], [])
        outcome = applied['cold']['outcome']
        self.assertEqual(len(outcome), 1)
        self.assertEqual(outcome[0]['decision'], 'observed_state_mismatch')
        self.assertEqual(outcome[0]['detail']['mismatched'], {'y': {'left': [9], 'right': [0]}})
        cabinet = self.folder/'ordinary-applied-cabinet.sqlite'
        with closing(sqlite3.connect(cabinet)) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM catalog').fetchone()[0], 0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM outcome').fetchone()[0], 1)
        left, right = traces(FIXTURE)
        program, _, _ = semantic_prefix(left, right)
        retry = publish(cabinet, left, right, program, 'semantic')
        self.assertEqual(retry['decision'], 'prefix_published')
        self.assertEqual([row['ident'] for row in retry['cold']['catalog']], ['a', 'b', 'z'])
        self.assertEqual(len(retry['cold']['outcome']), 1)

    def test_revised_y_source_delivers_all_five(self):
        changed = self.results['changed']
        self.assertEqual(changed['decision'], 'prefix_published')
        self.assertEqual(self.catalog_idents('changed'), ['a', 'b', 'x', 'y', 'z'])
        y = changed['cold']['catalog'][3]
        self.assertEqual(y['reads'], ['B'])
        self.assertEqual(y['observed'], [0])
        self.assertEqual(changed['left_reads']['y'], [0])
        self.assertEqual(changed['right_reads']['y'], [0])
        left, right = traces(FIXTURE, REVISED)
        program, _, excluded = semantic_prefix(left, right)
        self.assertEqual(program, ['a', 'b', 'x', 'y', 'z'])
        self.assertEqual(excluded, {})


class PrefixAlgorithmTest(unittest.TestCase):
    def test_longer_trace_duplicate_reads_and_stable_order(self):
        left, right = traces(LONG)
        program, reads, excluded = semantic_prefix(left, right)
        self.assertEqual(program, ['p', 'q', 'r', 's', 't'])
        self.assertEqual(reads['q'], [1, 1])
        self.assertEqual(reads['t'], [3, 2])
        self.assertEqual(excluded['n'], 'read_mismatch')
        self.assertEqual(excluded['m'], 'depends_on_excluded:n')
        swapped, swapped_reads, _ = semantic_prefix(right, left)
        self.assertEqual(swapped, program)
        self.assertEqual(swapped_reads, reads)

    def test_longer_trace_publish_and_cold_recheck(self):
        left, right = traces(LONG)
        program, _, _ = semantic_prefix(left, right)
        with TemporaryDirectory() as directory:
            entry = publish(Path(directory)/'cabinet.sqlite', left, right, program, 'semantic')
        self.assertEqual(entry['decision'], 'prefix_published')
        self.assertEqual([row['ident'] for row in entry['cold']['catalog']], ['p', 'q', 'r', 's', 't'])
        self.assertEqual(entry['cold']['catalog'][1]['observed'], [1, 1])

    def test_unselected_predecessor_blocks_dependents(self):
        fixture = {
            'left': ['p', 'q', 'r'],
            'right': ['p', 'q', 'r'],
            'actions': {
                'p': {'primary': 'seed-p', 'reads': [], 'writes': {'k1': 1}},
                'q': {'primary': 'fold-q', 'reads': ['k1'], 'writes': {'k2': 2}},
                'r': {'primary': 'read-r', 'reads': ['k2'], 'writes': {}},
            },
        }
        left, right = traces(fixture)
        right[0] = dict(right[0], writes={'k1': 9})
        program, _, excluded = semantic_prefix(left, right)
        self.assertEqual(program, [])
        self.assertEqual(excluded['p'], 'identity_mismatch')
        self.assertEqual(excluded['q'], 'read_mismatch')
        self.assertEqual(excluded['r'], 'depends_on_excluded:q')

    def test_mutually_conflicting_pair_is_cyclic(self):
        fixture = {
            'left': ['x', 'y'],
            'right': ['y', 'x'],
            'actions': {
                'x': {'primary': 'set-x', 'reads': [], 'writes': {'K': 1}},
                'y': {'primary': 'set-y', 'reads': [], 'writes': {'K': 2}},
            },
        }
        left, right = traces(fixture)
        program, _, excluded = semantic_prefix(left, right)
        self.assertEqual(program, [])
        self.assertEqual(excluded, {'x': 'cyclic_dependency', 'y': 'cyclic_dependency'})

    def test_strict_prefix_is_literal(self):
        left, right = traces(FIXTURE)
        self.assertEqual(strict_prefix(left, right), [])
        self.assertEqual(strict_prefix(left, left), ['a', 'b', 'x', 'y', 'z'])


class ObservationPrefixProbeTest(unittest.TestCase):
    def test_primary_name_is_not_a_complete_conflict_witness(self):
        with TemporaryDirectory() as directory:
            results = probe_audit(FIXTURE, Path(directory))
        self.assertEqual([row['ident'] for row in results['semantic']['cold']['catalog']], ['a', 'b', 'z'])
        self.assertEqual(results['ordinary-applied']['decision'], 'observed_state_mismatch')


if __name__ == '__main__':
    unittest.main()
