"""Acceptance tests for the load-surface deliverable.

Covers the five acceptance items: both independent authorisations cold-read
their own table, the ordinary total order and the missing replica slew are
rejected by the real receiver, replacing the real sample makes the old table
stale and reissues it, discrete gaps / tied optima / larger sparse tables are
stable on rerun, and missing source or failed installation leaves an atomic
cold-empty surface backed by an independently replayable native ledger.
"""

import json
import random
import sqlite3
import unittest
from contextlib import closing
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.load_surface import (
    MAX_TIERS, audit, canonical, current_samples, install, loss, monotone, native,
    optimize, produce, produce_from_fixture, validate_tiers, within_replica_step,
)
from watchcourt.store import connect, replay, rows


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = json.loads((ROOT / 'fixtures' / 'load-surface.json').read_text())


def brute_force(samples, levels, step=None, total_order=False, guard_floor=False):
    ordered = canonical(samples)
    count = len(ordered)

    def ok(values):
        return (monotone(ordered, values)
                and within_replica_step(ordered, values, step)
                and (not total_order or all(values[i] <= values[i + 1] for i in range(count - 1)))
                and (not guard_floor or all(value >= row['target'] for value, row in zip(values, ordered))))

    feasible_values = [values for values in product(range(levels), repeat=count) if ok(values)]
    best = min(loss(ordered, values) for values in feasible_values)
    return best, sorted(values for values in feasible_values if loss(ordered, values) == best)


def write_fixture(readings, levels=10, step=4, budget=15):
    return dict(levels=levels, replica_step=step, maintenance_budget=budget, readings=readings)


def build_native(folder, readings, name='native.sqlite', changed=False):
    fixture = write_fixture(readings)
    path = Path(folder) / name
    with closing(connect(path)) as db:
        samples, denied = native(db, fixture, changed)
    return path, samples, denied


def cold_read(path):
    with closing(sqlite3.connect(path)) as db:
        return [tuple(row) for row in db.execute('SELECT name,value,receipt FROM surface ORDER BY name')]


def surface_tables(path):
    with closing(sqlite3.connect(path)) as db:
        return [row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")]


class AuthorisationTest(unittest.TestCase):
    def test_guard_and_maintenance_each_cold_read_their_own_table(self):
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            guard = produce_from_fixture(folder / 'guard-native.sqlite', folder / 'guard.sqlite',
                                         FIXTURE, 'guard')
            maintenance = produce_from_fixture(folder / 'maintenance-native.sqlite',
                                               folder / 'maintenance.sqlite', FIXTURE, 'maintenance')
            self.assertEqual(guard['decision'], 'surface_installed')
            self.assertEqual(guard['proposed'], [8, 8, 8, 8])
            self.assertEqual(guard['loss'], 52)
            self.assertEqual(guard['cold'], [(k, 8, r) for k, r in zip(
                'ABCD', ['read-node-a', 'read-node-b', 'read-node-c', 'read-node-d'])])
            self.assertEqual(maintenance['decision'], 'surface_installed')
            self.assertEqual(maintenance['proposed'], [2, 6, 2, 6])
            self.assertEqual(maintenance['loss'], 14)
            self.assertEqual(cold_read(folder / 'guard.sqlite'), guard['cold'])
            self.assertEqual(cold_read(folder / 'maintenance.sqlite'), maintenance['cold'])
            self.assertEqual([row[1] for row in cold_read(folder / 'maintenance.sqlite')], [2, 6, 2, 6])

    def test_guard_floor_rejects_below_target(self):
        readings = FIXTURE['readings']
        samples = canonical([dict(row, receipt='r-' + row['name']) for row in readings])
        with TemporaryDirectory() as directory:
            result = install(Path(directory) / 'out.sqlite', samples,
                             dict(source=[row['receipt'] for row in samples], values=[7, 7, 7, 7]),
                             'guard', 10, None, 4)
            self.assertEqual(result['decision'], 'guard_floor')
            self.assertEqual(result['cold'], [])

    def test_maintenance_budget_rejects_whole_table(self):
        samples = canonical([dict(row, receipt='r-' + row['name']) for row in FIXTURE['readings']])
        with TemporaryDirectory() as directory:
            result = install(Path(directory) / 'out.sqlite', samples,
                             dict(source=[row['receipt'] for row in samples], values=[2, 6, 2, 6]),
                             'maintenance', 10, 13, 4)
            self.assertEqual(result['decision'], 'trim_budget')
            self.assertEqual(result['cold'], [])


class RejectionTest(unittest.TestCase):
    def setUp(self):
        self.temporary = TemporaryDirectory()
        self.folder = Path(self.temporary.name)

    def tearDown(self):
        self.temporary.cleanup()

    def test_ordinary_total_order_hits_trim_budget(self):
        native_path, _, _ = build_native(self.folder, FIXTURE['readings'], 'n.sqlite')
        result = produce(native_path, self.folder / 'out.sqlite', 'maintenance', levels=10,
                         step=FIXTURE['replica_step'], budget=15, total_order=True)
        self.assertEqual(result['decision'], 'trim_budget')
        self.assertEqual(result['proposed'], [2, 2, 2, 6])
        self.assertEqual(result['loss'], 22)
        self.assertEqual(result['cold'], [])
        self.assertIn('surface', surface_tables(self.folder / 'out.sqlite'))

    def test_missing_replica_slew_is_rejected(self):
        # The partial-order optimum 1,6,1,6 costs 9 but breaks the real step.
        native_path, _, _ = build_native(self.folder, FIXTURE['readings'], 'n.sqlite')
        native_samples = None
        with closing(connect(native_path)) as db:
            native_samples = current_samples(db)
        receipt = [row['receipt'] for row in native_samples]
        result = install(self.folder / 'out.sqlite', native_samples,
                         dict(source=receipt, values=[1, 6, 1, 6]), 'maintenance', 10, 15, 4)
        self.assertEqual(result['decision'], 'replica_slew')
        self.assertEqual(result['loss'], 9)
        self.assertEqual(result['cold'], [])


class ReplacementTest(unittest.TestCase):
    def test_replaced_sample_invalidates_old_table_and_reissues(self):
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            old_native, old_samples, _ = build_native(folder, FIXTURE['readings'], 'old-native.sqlite')
            maintenance = produce(old_native, folder / 'maintenance.sqlite', 'maintenance', levels=10,
                                  step=4, budget=15)
            self.assertEqual(maintenance['decision'], 'surface_installed')
            old_cold = maintenance['cold']
            new_native, new_samples, denied = build_native(folder, FIXTURE['readings'],
                                                           'new-native.sqlite', changed=True)
            # The old UID sample cannot masquerade as the current reading.
            stale = produce(new_native, folder / 'stale.sqlite', 'maintenance', levels=10, step=4,
                            budget=15, consumer='other')
            self.assertEqual(stale['cold'], [])
            # A stale card applied to the new receipts is rejected outright.
            with closing(connect(new_native)) as db:
                accepted = current_samples(db)
            stale_table = install(folder / 'old-card.sqlite', accepted,
                                  dict(source=[row['receipt'] for row in old_samples], values=[2, 6, 2, 6]),
                                  'maintenance', 10, 15, 4)
            self.assertEqual(stale_table['decision'], 'stale_sample')
            self.assertEqual(stale_table['cold'], [])
            self.assertNotEqual([row[2] for row in old_cold], [row['receipt'] for row in accepted])
            fresh = produce(new_native, folder / 'fresh.sqlite', 'maintenance', levels=10, step=4,
                            budget=15)
            self.assertEqual(fresh['decision'], 'surface_installed')
            self.assertEqual(fresh['proposed'], [5, 6, 5, 6])
            self.assertEqual(fresh['loss'], 5)
            self.assertEqual(fresh['cold'][2], ('C', 5, 'read-node-c-new'))
            self.assertIn('execution_blocked', denied)


class StabilityTest(unittest.TestCase):
    def test_discrete_gap_and_tied_optima_rerun_identically(self):
        # Discrete gap: no tier may sit at target 3 because a one-replica
        # neighbour caps the rise; exact search must land on the same table.
        readings = [
            dict(name='A', uid='ua', queue=0, replicas=0, target=0, weight=3),
            dict(name='B', uid='ub', queue=0, replicas=1, target=4, weight=5),
            dict(name='C', uid='uc', queue=1, replicas=0, target=0, weight=3),
        ]
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            native_path, _, _ = build_native(folder, readings, 'n.sqlite', )
            first = produce(native_path, folder / 'a.sqlite', 'maintenance', levels=10, step=1, budget=100)
            second = produce(native_path, folder / 'b.sqlite', 'maintenance', levels=10, step=1, budget=100)
            self.assertEqual(first['decision'], 'surface_installed')
            self.assertEqual(first['cold'], second['cold'])
            self.assertEqual(first['proposed'], second['proposed'])

    def test_tied_optimum_uses_lexicographic_whole_table(self):
        # Three maximally-tied optima; the lowest whole table after sorting by
        # queue then replicas wins.
        samples = [
            dict(name='A', queue=0, replicas=0, target=2, weight=3, receipt='rA'),
            dict(name='B', queue=0, replicas=1, target=2, weight=4, receipt='rB'),
            dict(name='C', queue=1, replicas=0, target=0, weight=3, receipt='rC'),
        ]
        values, cost = optimize(samples, 4)
        self.assertEqual(values, [0, 2, 0])
        self.assertEqual(cost, loss(canonical(samples), values))

    def test_large_sparse_table_is_exact_and_bounded(self):
        rng = random.Random(7)
        coordinates = rng.sample([(q, r) for q in range(14) for r in range(14)], MAX_TIERS)
        readings = [dict(name='n%02d' % i, uid='u%02d' % i, queue=q, replicas=r,
                         target=rng.randrange(10), weight=rng.randint(1, 9))
                    for i, (q, r) in enumerate(coordinates)]
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            native_path, samples, _ = build_native(folder, readings, 'n.sqlite')
            first = produce(native_path, folder / 'a.sqlite', 'maintenance', levels=10, step=4, budget=100000)
            second = produce(native_path, folder / 'b.sqlite', 'maintenance', levels=10, step=4, budget=100000)
            self.assertEqual(len(samples), MAX_TIERS)
            self.assertEqual(first['decision'], 'surface_installed')
            self.assertEqual(first['cold'], second['cold'])
            ordered = canonical(samples)
            self.assertTrue(monotone(ordered, first['proposed']))
            self.assertTrue(within_replica_step(ordered, first['proposed'], 4))
            self.assertTrue(all(0 <= value < 10 for value in first['proposed']))
            self.assertEqual(first['loss'], loss(ordered, first['proposed']))

    def test_more_than_maximum_tiers_is_rejected(self):
        readings = [dict(name='n%03d' % i, uid='u%03d' % i, queue=i // 10, replicas=i % 10,
                         target=5, weight=1) for i in range(MAX_TIERS + 1)]
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            native_path, _, _ = build_native(folder, readings, 'n.sqlite')
            result = produce(native_path, folder / 'out.sqlite', 'maintenance', levels=10, step=4)
            self.assertEqual(result['decision'], 'too_many_tiers')
            self.assertEqual(result['cold'], [])


class AtomicityTest(unittest.TestCase):
    def setUp(self):
        self.temporary = TemporaryDirectory()
        self.folder = Path(self.temporary.name)

    def tearDown(self):
        self.temporary.cleanup()

    def test_old_uid_receipt_is_not_promoted_to_current_reading(self):
        # Replacing C makes the old ``read-node-c`` execution gate-blocked, so it
        # never becomes a receipt at all.  The trusted mirror shows
        # ``node-c-new`` and only the new receipt may back the current reading;
        # a card citing the old id must be rejected as stale.
        native_path, _, denied = build_native(self.folder, FIXTURE['readings'], 'n.sqlite', changed=True)
        with closing(connect(native_path)) as db:
            accepted = {row['name']: row for row in current_samples(db)}
            receipts = [row['id'] for row in rows(db, 'SELECT id FROM execution_receipts ORDER BY id')]
            samples = current_samples(db)
        self.assertIn('execution_blocked', denied)
        self.assertEqual(accepted['C']['uid'], 'node-c-new')
        self.assertEqual(accepted['C']['receipt'], 'read-node-c-new')
        self.assertNotIn('read-node-c', receipts)
        stale = install(self.folder / 'old-card.sqlite', samples,
                        dict(source=['read-node-a', 'read-node-b', 'read-node-c', 'read-node-d'],
                             values=[5, 6, 5, 6]), 'maintenance', 10, 15, 4)
        self.assertEqual(stale['decision'], 'stale_sample')
        self.assertEqual(stale['cold'], [])

    def test_missing_source_leaves_cold_empty_and_rejects(self):
        result = produce(self.folder / 'absent.sqlite', self.folder / 'out.sqlite', 'maintenance',
                         levels=10, step=4, budget=15)
        self.assertEqual(result['decision'], 'no_source')
        self.assertEqual(result['cold'], [])

    def test_failed_install_clears_previously_installed_table(self):
        native_path, samples, _ = build_native(self.folder, FIXTURE['readings'], 'n.sqlite')
        good = produce(native_path, self.folder / 'out.sqlite', 'maintenance', levels=10, step=4, budget=15)
        self.assertEqual(good['decision'], 'surface_installed')
        self.assertEqual(len(cold_read(self.folder / 'out.sqlite')), 4)
        # Non-integer weight is a bad card: the old four rows must not survive.
        bad_samples = [dict(row) for row in samples]
        bad_samples[0] = dict(bad_samples[0], weight=0)
        rejected = install(self.folder / 'out.sqlite', bad_samples,
                           dict(source=[row['receipt'] for row in bad_samples], values=[2, 6, 2, 6]),
                           'maintenance', 10, 15, 4)
        self.assertEqual(rejected['decision'], 'bad_slots')
        self.assertEqual(rejected['cold'], [])
        self.assertEqual(cold_read(self.folder / 'out.sqlite'), [])

    def test_native_ledger_replays_independently(self):
        native_path, _, _ = build_native(self.folder, FIXTURE['readings'], 'n.sqlite')
        produce(native_path, self.folder / 'out.sqlite', 'maintenance', levels=10, step=4, budget=15)
        report = replay(native_path)
        self.assertTrue(report['verified'], report['divergences'])
        self.assertGreater(report['decisions'], 0)

    def test_duplicate_coordinate_cannot_be_distinct_tier(self):
        samples = [
            dict(name='A', queue=0, replicas=0, target=2, weight=1, receipt='rA'),
            dict(name='B', queue=0, replicas=0, target=4, weight=1, receipt='rB'),
        ]
        self.assertEqual(validate_tiers(canonical(samples), 10), 'duplicate_coordinate')
        with closing(sqlite3.connect(self.folder / 'dup.sqlite')) as db:
            db.execute('CREATE TABLE surface(name TEXT PRIMARY KEY,value INTEGER,receipt TEXT)')
            db.commit()
        result = install(self.folder / 'dup.sqlite', canonical(samples),
                         dict(source=['rA', 'rB'], values=[2, 4]), 'maintenance', 10, 15, 4)
        self.assertEqual(result['decision'], 'duplicate_coordinate')
        self.assertEqual(result['cold'], [])


class GroundTruthTest(unittest.TestCase):
    def test_optimizer_matches_brute_force_on_small_tables(self):
        rng = random.Random(99)
        pool = [(q, r) for q in range(3) for r in range(3)]
        for _ in range(60):
            levels = rng.choice([2, 3, 4, 5])
            count = rng.randint(1, 5)
            coordinates = rng.sample(pool, count)
            samples = [dict(name=chr(65 + i), queue=q, replicas=r, target=rng.randrange(levels),
                            weight=rng.randint(1, 6)) for i, (q, r) in enumerate(coordinates)]
            step = rng.choice([None, 0, 1, 2, 3])
            total = rng.choice([False, True])
            floor = rng.choice([False, True])
            want, tied = brute_force(samples, levels, step, total, floor)
            got, cost = optimize(samples, levels, step, total, floor)
            self.assertEqual(cost, want, (samples, step, total, floor))
            # The receiver's declared tie-break is the lexicographically first
            # whole table among the tied optima (already sorted by queue/replica).
            self.assertEqual(tuple(got), tied[0], (samples, step, total, floor))

    def test_manual_ground_truth_and_audit_replay(self):
        with TemporaryDirectory() as directory:
            result = audit(FIXTURE, Path(directory))
        self.assertEqual(result['guard']['proposed'], [8, 8, 8, 8])
        self.assertEqual(result['maintenance']['proposed'], [2, 6, 2, 6])
        self.assertEqual(result['ordinary-wide']['proposed'], [2, 2, 2, 6])
        self.assertEqual(result['ordinary-no-slew']['decision'], 'replica_slew')
        self.assertEqual(result['ordinary-live']['decision'], 'trim_budget')
        self.assertTrue(all(case['native_replay']['verified'] for case in result.values()))


if __name__ == '__main__':
    unittest.main()
