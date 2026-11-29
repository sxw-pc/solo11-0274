import json
import sqlite3
import unittest
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.ribbon_probe import audit, minimum_plan, ordinary_background, publish, runs

FIXTURE = Path('fixtures/watch-ribbon.json')


def simulate(target, program):
    cells = ['.'] * len(target)
    for left, right, code in program:
        cells[left:right] = [code] * (right - left)
    return ''.join(cells)


def brute_force_plans(target, beats):
    """Every ordered ``beats``-length range program that reaches the target."""
    states = sorted(set(target))
    cell_range = range(len(target))
    commands = [(left, right, code)
                for left in cell_range
                for right in range(left + 1, len(target) + 1)
                for code in states]

    def walk(depth, cells, chosen):
        if depth == beats:
            return [list(chosen)] if ''.join(cells) == target else []
        found = []
        for command in commands:
            left, right, code = command
            nxt = cells[:]
            nxt[left:right] = [code] * (right - left)
            found += walk(depth + 1, nxt, chosen + [command])
        return found

    return walk(0, ['.'] * len(target), [])


class RibbonPlanTest(unittest.TestCase):
    def setUp(self):
        self.fixture = json.loads(FIXTURE.read_text(encoding='utf-8-sig'))

    def test_two_contracts_reach_same_case_at_different_minimum_beat_counts(self):
        with TemporaryDirectory() as directory:
            results = audit(self.fixture, Path(directory))
        isolated = [state for _, state in results['isolated']['frames']]
        live = [state for _, state in results['live']['frames']]
        self.assertEqual(len(isolated), 5)
        self.assertEqual(len(live), 9)
        self.assertNotEqual(isolated[0], live[0])
        self.assertEqual(isolated[0], 'aaaaaaaaa')
        self.assertEqual(live[0], 'a........')
        self.assertEqual(isolated[-1], live[-1], self.fixture['target'])
        # Every live beat keeps a prefix of finished cells and never rewrites.
        for before, after in zip(live, live[1:]):
            for old, new in zip(before, after):
                self.assertTrue(old == '.' or old == new)
        # The isolated band really is the cheapest possible.
        self.assertEqual(minimum_plan(self.fixture['target'])[0], len(self.fixture['isolated']))

    def test_ordinary_seven_beat_stays_reproducible_while_five_slots_install_minimum(self):
        with TemporaryDirectory() as directory:
            results = audit(self.fixture, Path(directory))
        expected_ordinary = [[0, 9, 'a'], [1, 2, 'b'], [2, 3, 'c'],
                             [3, 4, 'b'], [5, 6, 'd'], [6, 7, 'e'], [7, 8, 'd']]
        self.assertEqual(ordinary_background(self.fixture['target']), expected_ordinary)
        self.assertEqual(results['ordinary-wide']['decision'], 'installed')
        self.assertEqual(len(results['ordinary-wide']['frames']), 7)
        self.assertEqual(results['ordinary-wide']['attempted'], ordinary_background(self.fixture['target']))
        self.assertEqual(results['ordinary-narrow']['decision'], 'command_slots_exhausted')
        self.assertEqual(results['optimized-narrow']['decision'], 'installed')
        self.assertEqual(results['optimized-narrow']['attempted'], self.fixture['isolated'])
        self.assertEqual(len(results['optimized-narrow']['frames']), 5)

    def test_nested_ties_resolve_to_first_ordered_program(self):
        # Two background "a" islands nested inside a wide "b" band: 26 optimal
        # three-beat programs exist, and the first ordered list is the answer.
        target = 'aabbaabb'
        expected = [[0, 2, 'a'], [2, 8, 'b'], [4, 6, 'a']]
        cost, program = minimum_plan(target)
        self.assertEqual((cost, program), (3, expected))
        optimal = brute_force_plans(target, 3)
        self.assertEqual(program, [list(entry) for entry in min(optimal)])
        self.assertEqual(simulate(target, program), target)

        # An overlapping run pair is an even smaller tied family.
        target = 'ababa'
        cost, program = minimum_plan(target)
        self.assertEqual(cost, 3)
        self.assertEqual(simulate(target, program), target)
        self.assertEqual(program, [list(entry) for entry in min(brute_force_plans(target, 3))])

    def test_changed_source_enters_new_plan_and_stale_band_is_rejected(self):
        with TemporaryDirectory() as directory:
            results = audit(self.fixture, Path(directory))
        changed = results['optimized-changed']
        self.assertEqual(changed['decision'], 'installed')
        self.assertEqual(changed['target'], 'abcbfdeda')
        self.assertIn([4, 5, 'f'], changed['attempted'])
        self.assertEqual(changed['frames'][-1][1], 'abcbfdeda')
        self.assertEqual(changed['released'][0][1][4],
                         {'id': 'v10', 'uid': 'uid-4', 'version': 10})
        stale = results['changed-source']
        self.assertEqual(stale['decision'], 'wrong_final_ribbon')
        self.assertEqual(stale['frames'], [])
        self.assertEqual(stale['released'], [])

    def test_failure_never_publishes_a_half_band(self):
        target = self.fixture['target']
        with TemporaryDirectory() as directory:
            panel = Path(directory) / 'panel.sqlite'
            result = publish(panel, target, ['v1'], ordinary_background(target), 5, False)
            self.assertEqual(result['decision'], 'command_slots_exhausted')
            self.assertEqual(result['frames'], [])
            self.assertEqual(result['released'], [])
            with sqlite3.connect(panel) as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM frame').fetchone()[0], 0)
                self.assertEqual(db.execute('SELECT COUNT(*) FROM release').fetchone()[0], 0)

            live_panel = Path(directory) / 'live.sqlite'
            rejected = publish(live_panel, target, ['v1'], [[0, 9, 'a']], 5, True)
            self.assertEqual(rejected['decision'], 'live_false_signal')
            self.assertEqual(rejected['frames'], [])
            with sqlite3.connect(live_panel) as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM frame').fetchone()[0], 0)

    def test_plan_contract_enforces_size_and_nonempty_states(self):
        with self.assertRaises(ValueError):
            minimum_plan('a' * 81)
        self.assertEqual(minimum_plan(''), (0, []))
        self.assertEqual(minimum_plan('aaaa'), (1, [[0, 4, 'a']]))

    def test_live_band_matches_one_command_per_target_run(self):
        for target in ['abcbadeda', 'aabbaabb', 'aabbaa', 'abcabcabc']:
            band = runs(target)
            for left, right in zip(band, band[1:]):
                self.assertLess(left, right)
            with TemporaryDirectory() as directory:
                panel = Path(directory) / 'band.sqlite'
                result = publish(panel, target, ['v'], band, len(target), True)
            self.assertEqual(result['decision'], 'installed')
            self.assertEqual(len(result['frames']), len(band))
            self.assertEqual(result['frames'][-1][1], target)


if __name__ == '__main__':
    unittest.main()
