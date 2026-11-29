import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.pair_test_probe import audit
from watchcourt.reconcile_pairs import (
    REQUIRED,
    coverage,
    decide,
    greedy,
    interlock_violations,
    missing,
    pairs,
    solve,
)

ROOT = Path(__file__).resolve().parents[1]
ALL_PROFILES = [format(i, '04b') for i in range(16)]
SHUTDOWN = ['0000', '0011', '0101', '1001', '1110']
EXERCISE = ['1111', '0001', '0010', '0100', '1000']


class ReconcilePairsTest(unittest.TestCase):
    def setUp(self):
        # Receipt ids mirror the real gate naming read-<profile>.
        self.facts = {p: 'read-' + p for p in ALL_PROFILES}

    def test_required_grid_has_six_pairs_times_four_cells(self):
        self.assertEqual(len(REQUIRED), 24)
        self.assertEqual(len(pairs('0000')), 6)
        cells = {(l, r) for l, r, _ in REQUIRED}
        self.assertEqual(len(cells), 6)
        self.assertEqual(sorted(cells), sorted({(l, r) for l in range(4)
                                                for r in range(l + 1, 4)}))

    def test_greedy_builds_six_irredundant_runs(self):
        plan = greedy(self.facts, '0000')
        self.assertEqual(plan, ['0000', '1111', '0011', '1100', '0101', '1010'])
        self.assertEqual(coverage(plan), REQUIRED)
        for profile in plan:
            rest = [p for p in plan if p != profile]
            self.assertTrue(missing(rest), profile)

    def test_greedy_anchor_must_be_a_real_receipt(self):
        with self.assertRaises(KeyError):
            greedy({}, '0000')

    def test_solve_shutdown_returns_lexicographic_first_minimum_plan(self):
        plan = solve(self.facts, '0000', 5)
        self.assertEqual(plan, SHUTDOWN)
        self.assertEqual(missing(plan), [])
        # Four slots cannot hold any legal suite for the sixteen four-axis runs.
        self.assertIsNone(solve(self.facts, '0000', 4))

    def test_solve_exercise_single_relay_interlock_is_unique(self):
        plan = solve(self.facts, '1111', 5, interlock=True)
        self.assertEqual(plan, EXERCISE)
        self.assertEqual(interlock_violations(plan, '1111'), [])
        # Anchor exemption: the full-load origin itself may hold four relays.
        self.assertEqual(plan[0].count('1'), 4)

    def test_interlock_flags_second_and_later_multi_relay_runs(self):
        bad = ['1111', '0011', '0101', '1001', '1110']
        self.assertEqual(interlock_violations(bad, '1111'), bad[1:])
        without_interlock = solve(self.facts, '1111', 5, interlock=False)
        self.assertEqual(without_interlock[0], '1111')
        with_interlock = solve(self.facts, '1111', 5, interlock=True)
        self.assertEqual(interlock_violations(with_interlock, '1111'), [])

    def test_solve_never_fabricates_unexecuted_profiles(self):
        partial = {p: self.facts[p] for p in self.facts if p != '0011'}
        plan = solve(partial, '0000', 5)
        self.assertIsNotNone(plan)
        self.assertNotIn('0011', plan)
        self.assertEqual(coverage(plan), REQUIRED)
        self.assertEqual(plan, ['0000', '0101', '0110', '1011', '1100'])
        # Removing too many receipts makes the five-slot rack explicitly unsolvable.
        sparse = {p: partial[p] for p in ('0000', '0001', '0010', '0100', '1000')}
        self.assertIsNone(solve(sparse, '0000', 5))

    def test_changed_uid_forces_recompute_or_explicit_no_solution(self):
        stale_plan = list(SHUTDOWN)
        facts = {p: self.facts[p] for p in self.facts if p != '0011'}
        # Reusing the old paper plan against current receipts is stale, never cold-written.
        self.assertEqual(decide(facts, '0000', stale_plan, 5), 'stale_profile')
        recomputed = solve(facts, '0000', 5)
        self.assertEqual(decide(facts, '0000', recomputed, 5), 'suite_written')
        self.assertNotEqual(recomputed, stale_plan)

    def test_decide_covers_every_rejection_path(self):
        self.assertEqual(decide(self.facts, '0000', SHUTDOWN, 5), 'suite_written')
        self.assertEqual(decide(self.facts, '1111', SHUTDOWN, 5, interlock=True),
                         'invalid_anchor')
        self.assertEqual(decide(self.facts, '1111',
                                ['1111', '0011', '0101', '1001', '1110'], 5, True),
                         'relay_interlock')
        self.assertEqual(decide(self.facts, '0000',
                                ['0000', '1111', '0011', '1100', '0101', '1010'], 5),
                         'suite_slots_exhausted')
        self.assertEqual(decide(self.facts, '0000',
                                ['0000', '0001', '0010', '0100', '1000'], 5),
                         'invalid_coverage')
        self.assertEqual(decide(self.facts, '0000', ['0000', '0000'], 5),
                         'invalid_coverage')
        self.assertEqual(decide(self.facts, '0000', [], 5), 'invalid_anchor')
        self.assertEqual(decide({}, '0000', SHUTDOWN, 5), 'stale_profile')

    def test_solutions_are_stable_and_order_insensitive(self):
        shuffled = dict(reversed(list(self.facts.items())))
        self.assertEqual(solve(shuffled, '0000', 5), SHUTDOWN)
        self.assertEqual(solve(shuffled, '1111', 5, interlock=True), EXERCISE)
        self.assertEqual(greedy(shuffled, '0000'),
                         greedy(self.facts, '0000'))


class PairTestProbeTest(unittest.TestCase):
    def test_real_gate_variations_and_pairwise_coverage(self):
        f = json.loads((ROOT / 'fixtures' / 'reconcile-pairs.json').read_text(
            encoding='utf-8-sig'))
        with TemporaryDirectory() as folder:
            result = audit(f, Path(folder))
        for label, entry in result.items():
            with self.subTest(label=label):
                self.assertTrue(entry['replay']['verified'])
                if entry['decision'] != 'suite_written':
                    self.assertEqual(entry['cold'], [])
        self.assertEqual(result['shutdown']['cold'],
                         [(p, 'read-' + p) for p in SHUTDOWN])
        self.assertEqual(result['exercise']['cold'],
                         [(p, 'read-' + p) for p in EXERCISE])
        self.assertEqual(result['source-changed']['plan'],
                         ['0000', '0101', '0110', '1011', '1100'])
