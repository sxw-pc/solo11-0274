import json
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt import gauge_restore as gr
from watchcourt.gauge_probe import accepted, plant
from watchcourt.store import connect, rows

ROOT = Path(__file__).resolve().parents[1]
SUMS = ROOT / 'fixtures' / 'gauge-sums.json'
REGRESSION = ROOT / 'fixtures' / 'gauge-restore-regression.json'


def load(path):
    return json.loads(path.read_text(encoding='utf-8'))


def settings_of(fixture):
    return {key: fixture[key] for key in ('first', 'repair_last', 'size', 'ceiling', 'step_limit')}


class SolverTest(unittest.TestCase):
    def test_regression_cases_match_expectations(self):
        fixture = load(REGRESSION)
        for case in fixture['cases']:
            with self.subTest(case=case['label']):
                result = gr.solve(case['settings'], case['slips'], case['mode'])
                expect = case['expect']
                self.assertEqual(result['decision'], expect['decision'])
                self.assertEqual(result['tape'], expect['tape'])
                if 'residues' in expect:
                    self.assertEqual(result['residues'], expect['residues'])
                if 'heads' in expect:
                    self.assertEqual(result['heads'], expect['heads'])

    def test_same_batch_three_authorizations_differ(self):
        fixture = load(SUMS)
        settings = settings_of(fixture)
        archive = gr.solve(settings, fixture['slips'], 'archive')
        conventional = gr.solve(settings, fixture['slips'], 'conventional')
        repair = gr.solve(settings, fixture['slips'], 'repair')
        self.assertEqual(archive['tape'], [1, 2, 1, 2, 2, 0])
        self.assertEqual(conventional['tape'], [1, 2, 1, 2, 1, 1])
        self.assertEqual(repair['tape'], [1, 3, 1, 2, 1, 1])
        self.assertEqual(conventional['residues']['y'], [-1, 0])
        self.assertEqual(repair['residues']['x'], [1, 1, 1])
        self.assertEqual(repair['heads'], {'x': 1, 'y': 0})

    def test_repair_requires_one_shared_offset_per_head(self):
        # A band can satisfy every slip independently yet still violate the
        # single-misaligned-head rule; it must not be emitted as a repair band.
        settings = {'first': 1, 'repair_last': 1, 'size': 3, 'ceiling': 3, 'step_limit': 2}
        slips = [['x', 0, 2, 3], ['x', 1, 3, 3]]
        conventional = gr.solve(settings, slips, 'conventional')
        self.assertEqual(conventional['decision'], 'band_restored')
        per_slip = conventional['residues']['x']
        self.assertEqual(len(set(per_slip)), 1)
        repair = gr.solve(settings, slips, 'repair')
        self.assertEqual(repair['decision'], 'band_restored')
        self.assertEqual(len(set(repair['residues']['x'])), 1)

    def test_scope_limits_are_enforced(self):
        too_long = {'first': 1, 'repair_last': 1, 'size': 33, 'ceiling': 3, 'step_limit': 2}
        self.assertEqual(gr.solve(too_long, [['x', 0, 2, 2]], 'repair')['decision'],
                         'scope_exceeded')
        many = {'first': 1, 'repair_last': 1, 'size': 6, 'ceiling': 3, 'step_limit': 2}
        slips = [['x', 0, 2, 2]] * 97
        self.assertEqual(gr.solve(many, slips, 'repair')['decision'], 'scope_exceeded')
        heads = {'first': 1, 'repair_last': 1, 'size': 6, 'ceiling': 3, 'step_limit': 2}
        slips = [[f'h{i}', 0, 2, 2] for i in range(5)]
        self.assertEqual(gr.solve(heads, slips, 'repair')['decision'], 'scope_exceeded')

    def test_long_board_repair(self):
        case = next(c for c in load(REGRESSION)['cases'] if c['label'] == 'long_board_repair')
        result = gr.solve(case['settings'], case['slips'], case['mode'])
        self.assertEqual(result['decision'], 'band_restored')
        self.assertEqual(result['tape'], case['expect']['tape'])
        self.assertLessEqual(len(result['tape']), 32)


class CommandTest(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.db_path = self.dir / 'native.sqlite'
        self.device = self.dir / 'device.sqlite'
        self.db = connect(str(self.db_path))
        plant(self.db, load(SUMS), False)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def restore(self, band='band', **fields):
        x = dict(event_id=band, id=band, op='restore', consumer='reader',
                 device=str(self.device), **fields)
        return gr.handle(self.db, x)

    def test_archive_and_repair_write_different_bands(self):
        archive = self.restore(band='archive', mode='archive')
        self.assertEqual(archive['decision'], 'band_restored')
        self.assertEqual(archive['tape'], [1, 2, 1, 2, 2, 0])
        self.assertEqual(archive['cold_tape'], [1, 2, 1, 2, 2, 0])
        repair = self.restore(band='repair', mode='repair')
        self.assertEqual(repair['tape'], [1, 3, 1, 2, 1, 1])
        self.assertEqual(repair['cold_tape'], [1, 3, 1, 2, 1, 1])
        self.assertEqual(gr.cold_read(self.db_path, 'archive'), [1, 2, 1, 2, 2, 0])
        self.assertEqual(gr.cold_read(self.db_path, 'repair'), [1, 3, 1, 2, 1, 1])

    def test_slip_provenance_points_at_delivered_versions(self):
        result = self.restore(mode='repair')
        self.assertEqual(result['decision'], 'band_restored')
        for slip in result['slips']:
            row = self.db.execute(
                'SELECT * FROM resource_versions WHERE id=?', (slip['source'],)).fetchone()
            self.assertIsNotNone(row)
            self.assertEqual(row['version'], slip['version'])
            mirror = self.db.execute(
                "SELECT * FROM mirror_entries WHERE consumer='reader' AND name=? "
                "AND uid=? AND version=? AND status='visible'",
                (row['name'], row['uid'], row['version'])).fetchone()
            self.assertIsNotNone(mirror)
            delivered = self.db.execute(
                "SELECT 1 FROM watch_events WHERE consumer='reader' AND version=? "
                "AND resource=? AND status='delivered'", (row['version'], row['id'])).fetchone()
            self.assertIsNotNone(delivered)

    def test_archive_band_cannot_be_confused_with_repair(self):
        archive = self.restore(mode='archive')
        self.assertEqual(archive['tape'][4], 2)
        self.assertEqual(archive['tape'][5], 0)
        # Cold native read is what actually landed.
        self.assertEqual(gr.cold_read(self.db_path, 'band'), [1, 2, 1, 2, 2, 0])

    def test_no_band_leaves_native_and_device_empty(self):
        self.assertEqual(self.restore(mode='repair')['decision'], 'band_restored')
        self.assertNotEqual(gr.cold_read(self.db_path, 'band'), [])
        # Drop delivered evidence: no band may be written, and the stale device
        # file must be cleared rather than left holding an old tape.
        self.db.execute('DELETE FROM watch_events')
        self.db.commit()
        result = self.restore(mode='repair')
        self.assertEqual(result['decision'], 'evidence_delivery')
        self.assertEqual(result['cold_tape'], [])
        self.assertEqual(gr.cold_read(self.db_path, 'band'), [])
        self.assertEqual(rows(self.db, 'SELECT * FROM gauge_ticks'), [])
        with closing(sqlite3.connect(str(self.device))) as dev:
            self.assertEqual(dev.execute('SELECT COUNT(*) FROM tape').fetchone()[0], 0)

    def test_tampered_ledger_identity_is_not_trusted(self):
        # Changing a ledger version without re-delivering it breaks the mirror
        # head identity join, so the batch is refused.
        self.db.execute("UPDATE resource_versions SET version=version+100 WHERE name='lane-4'")
        self.db.commit()
        result = self.restore(mode='repair')
        self.assertIn(result['decision'], ('evidence_identity', 'evidence_delivery'))
        self.assertEqual(result['tape'], [])
        self.assertEqual(result['cold_tape'], [])
        self.assertEqual(gr.cold_read(self.db_path, 'band'), [])

    def test_missing_delivery_is_not_trusted(self):
        self.db.execute('DELETE FROM watch_events')
        self.db.commit()
        result = self.restore(mode='repair')
        self.assertEqual(result['decision'], 'evidence_delivery')
        self.assertEqual(gr.cold_read(self.db_path, 'band'), [])


class RegressionFixtureTest(unittest.TestCase):
    def test_fixture_is_well_formed(self):
        fixture = load(REGRESSION)
        labels = [case['label'] for case in fixture['cases']]
        self.assertEqual(len(labels), len(set(labels)))
        for case in fixture['cases']:
            self.assertIn(case['mode'], gr.MODES)
            self.assertEqual(set(case), {'label', 'mode', 'settings', 'slips', 'expect'})


class LedgerIntegrationTest(unittest.TestCase):
    def test_run_persists_replayable_bands_in_one_batch(self):
        from watchcourt.store import replay, run
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            native = str(directory / 'native.sqlite')
            device = str(directory / 'device.sqlite')
            db = connect(native)
            plant(db, load(SUMS), False)
            archive = run(db, 'gauge-restore', dict(
                event_id='a', id='a', op='restore', mode='archive',
                consumer='reader', device=device))
            repair = run(db, 'gauge-restore', dict(
                event_id='r', id='r', op='restore', mode='repair',
                consumer='reader', device=device))
            self.assertEqual(archive['tape'], [1, 2, 1, 2, 2, 0])
            self.assertEqual(repair['tape'], [1, 3, 1, 2, 1, 1])
            self.assertEqual(gr.cold_read(native, 'a'), [1, 2, 1, 2, 2, 0])
            self.assertEqual(gr.cold_read(native, 'r'), [1, 3, 1, 2, 1, 1])
            self.assertEqual(replay(native)['verified'], True)
            db.close()


class AcceptanceTest(unittest.TestCase):
    """Five acceptance points, each on its own native and device database."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def fresh(self, label, moved=False):
        native = self.dir / f'{label}.sqlite'
        device = self.dir / f'{label}-device.sqlite'
        db = connect(str(native))
        plant(db, load(SUMS), moved)
        return db, native, device

    def restore(self, db, device, band, mode):
        return gr.handle(db, dict(event_id=band, id=band, op='restore',
                                  consumer='reader', device=str(device), mode=mode))

    def test_one_authorizations_sign_different_bands_and_sources(self):
        db, native, device = self.fresh('two_auth')
        archive = self.restore(db, device, 'archive', 'archive')
        repair = self.restore(db, device, 'repair', 'repair')
        self.assertEqual(archive['tape'], [1, 2, 1, 2, 2, 0])
        self.assertEqual(repair['tape'], [1, 3, 1, 2, 1, 1])
        self.assertNotEqual(archive['tape'], repair['tape'])
        self.assertEqual(gr.cold_read(native, 'archive'), [1, 2, 1, 2, 2, 0])
        self.assertEqual(gr.cold_read(native, 'repair'), [1, 3, 1, 2, 1, 1])
        # Every slip cites a real delivered ledger version.
        for band in ('archive', 'repair'):
            slips = rows(db, 'SELECT * FROM gauge_slips WHERE band=? ORDER BY ordinal', (band,))
            self.assertEqual(len(slips), 7)
            for slip in slips:
                ledger = db.execute('SELECT * FROM resource_versions WHERE id=?',
                                    (slip['source'],)).fetchone()
                self.assertEqual(ledger['version'], slip['version'])
        db.close()

    def test_conventional_control_reproduces_other_y_residues(self):
        db, native, device = self.fresh('control')
        conventional = self.restore(db, device, 'conv', 'conventional')
        self.assertEqual(conventional['tape'], [1, 2, 1, 2, 1, 1])
        self.assertEqual(conventional['residues']['y'], [-1, 0])
        self.assertEqual(conventional['residues']['x'], [0, 0, 0])
        settings = {key: load(SUMS)[key]
                    for key in ('first', 'repair_last', 'size', 'ceiling', 'step_limit')}
        status, residues = accepted(settings, load(SUMS)['slips'],
                                    conventional['tape'], 'repair')
        self.assertEqual(status, 'shared_head_mismatch')
        self.assertEqual(residues['x'], [0, 0, 0])
        self.assertEqual(residues['y'], [-1, 0])
        self.assertEqual(gr.cold_read(native, 'conv'), [1, 2, 1, 2, 1, 1])
        db.close()

    def test_conflicts_leave_cold_disk_without_partial_bands(self):
        db, native, device = self.fresh('conflict')
        good = self.restore(db, device, 'good', 'repair')
        self.assertEqual(good['tape'], [1, 3, 1, 2, 1, 1])
        # A hard slip that no band can satisfy.
        db.execute("UPDATE resource_versions SET body=? WHERE name='lane-1'",
                   (json.dumps(['hard', 2, 6, 99]),))
        db.commit()
        bad = self.restore(db, device, 'bad', 'repair')
        self.assertEqual(bad['decision'], 'no_band')
        self.assertEqual(bad['cold_tape'], [])
        self.assertEqual(gr.cold_read(native, 'bad'), [])
        self.assertEqual(rows(db, 'SELECT * FROM gauge_ticks WHERE band=?', ('bad',)), [])
        # The previously good band is untouched, and the device holds no tape.
        self.assertEqual(gr.cold_read(native, 'good'), [1, 3, 1, 2, 1, 1])
        with closing(sqlite3.connect(str(device))) as dev:
            self.assertEqual(dev.execute('SELECT COUNT(*) FROM tape').fetchone()[0], 0)
        db.close()

    def test_ledger_identity_and_delivery_reverified_on_the_same_version(self):
        db, native, device = self.fresh('identity')
        self.assertEqual(self.restore(db, device, 'ok', 'repair')['decision'],
                         'band_restored')
        # A ledger version bumped away from its mirror head breaks the join.
        db.execute("UPDATE resource_versions SET version=version+50 WHERE name='lane-5'")
        db.commit()
        refused = self.restore(db, device, 'stale', 'repair')
        self.assertIn(refused['decision'], ('evidence_identity', 'evidence_delivery'))
        self.assertEqual(gr.cold_read(native, 'stale'), [])
        db.close()

    def test_non_unique_multi_head_and_long_board_are_stable(self):
        fixture = load(REGRESSION)
        for case in fixture['cases']:
            with self.subTest(case=case['label']):
                first = gr.solve(case['settings'], case['slips'], case['mode'])
                second = gr.solve(case['settings'], case['slips'], case['mode'])
                self.assertEqual(first['tape'], second['tape'])
                self.assertEqual(first['decision'], case['expect']['decision'])
                self.assertEqual(first['tape'], case['expect']['tape'])
                if first['tape']:
                    levels = first['tape']
                    self.assertEqual(levels[0], case['settings']['first'])
                    self.assertTrue(all(0 <= v <= 3 for v in levels))
                    self.assertTrue(all(abs(a-b) <= case['settings']['step_limit']
                                        for a, b in zip(levels, levels[1:])))
                    if case['mode'] != 'archive':
                        self.assertEqual(levels[-1], case['settings']['repair_last'])


if __name__ == '__main__':
    unittest.main()
