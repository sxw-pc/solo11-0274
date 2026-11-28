import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from watchcourt.store import connect, one, replay, rows, run
from watchcourt.step_correction import (
    CorrectionError, _board, plan_correction, plant, run_order,
)


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / 'fixtures' / 'step-correction.json'
REGRESSION = ROOT / 'fixtures' / 'step-correction-regression.json'


def load(path):
    return json.loads(path.read_text(encoding='utf-8'))


class PlannerTests(unittest.TestCase):
    """Pure route selection: whole retained suffix, original order, signed bounds."""

    def test_whole_suffix_beats_keeping_the_observed_amount(self):
        # prime's observed 6 is signed but the fixed reserve needs 3 of the 7 in b;
        # prime=6 would leave only 1, yet a local greedy pick would still take 6.
        steps = [
            {'id': 'prime', 'from': 'b', 'to': 'c', 'lo': 2, 'hi': 6, 'observed': 6},
            {'id': 'reserve', 'from': 'b', 'to': 'd', 'lo': 3, 'hi': 3, 'observed': 3},
        ]
        plan = plan_correction({'a': 12, 'b': 7, 'c': 0, 'd': 0}, steps, 18, {})
        self.assertEqual(plan['amounts'], {'prime': 4, 'reserve': 3})
        self.assertEqual(plan['final'], {'a': 12, 'b': 0, 'c': 4, 'd': 3})

    def test_earlier_movable_step_must_look_ahead(self):
        # s0 could take 4, but then the fixed s1 has no stock to move.
        plan = plan_correction(
            {'a': 0, 'b': 4, 'c': 0, 'd': 0},
            [{'id': 's0', 'from': 'a', 'to': 'b', 'lo': 0, 'hi': 4, 'observed': 6},
             {'id': 's1', 'from': 'b', 'to': 'c', 'lo': 4, 'hi': 4, 'observed': 4}],
            8, {})
        self.assertEqual(plan['amounts'], {'s0': 0, 's1': 4})

    def test_multi_step_prefix_is_preferred_by_earliest_improvement(self):
        plan = plan_correction(
            {'a': 4, 'b': 2, 'c': 0, 'd': 2},
            [{'id': 's0', 'from': 'a', 'to': 'c', 'lo': 2, 'hi': 4, 'observed': 3},
             {'id': 's1', 'from': 'a', 'to': 'b', 'lo': 1, 'hi': 3, 'observed': 2},
             {'id': 's2', 'from': 'b', 'to': 'd', 'lo': 0, 'hi': 2, 'observed': 0}],
            8, {})
        self.assertEqual(plan['amounts']['s0'], 3)

    def test_falls_back_to_smaller_when_closer_amount_cannot_complete(self):
        # observed 4: 4 and 3 both fit stock, but only smaller values let the fixed
        # later step draw 3; among them 3 is closest to 4.
        plan = plan_correction(
            {'a': 0, 'b': 5, 'c': 0, 'd': 0},
            [{'id': 's0', 'from': 'b', 'to': 'c', 'lo': 0, 'hi': 5, 'observed': 4},
             {'id': 's1', 'from': 'b', 'to': 'd', 'lo': 3, 'hi': 3, 'observed': 3}],
            8, {})
        self.assertEqual(plan['amounts'], {'s0': 2, 's1': 3})

    def test_fixed_amount_never_changes(self):
        steps = [{'id': 'fixed', 'from': 'b', 'to': 'd', 'lo': 3, 'hi': 3, 'observed': 3}]
        plan = plan_correction({'a': 0, 'b': 3, 'c': 0, 'd': 0}, steps, 18, {})
        self.assertEqual(plan['amounts'], {'fixed': 3})

    def test_no_route_raises_and_does_not_half_apply(self):
        steps = [
            {'id': 's0', 'from': 'b', 'to': 'c', 'lo': 6, 'hi': 6, 'observed': 6},
            {'id': 's1', 'from': 'b', 'to': 'd', 'lo': 3, 'hi': 3, 'observed': 3},
        ]
        with self.assertRaises(CorrectionError):
            plan_correction({'a': 12, 'b': 7, 'c': 0, 'd': 0}, steps, 18, {})


class LocalLedgerTests(unittest.TestCase):
    """End-to-end against real SQLite source, Watch delivery and readout mirror."""

    def setUp(self):
        self.fixture = load(REGRESSION)
        self.regression = load(FIXTURE)
        self.db = None

    def _ledger(self, seat, board=None, mutate=None, reattached=False):
        self._tmp = TemporaryDirectory()
        self.path = Path(self._tmp.name) / 'db.sqlite'
        self.db = connect(str(self.path))
        board = dict(board or _board(self.regression))
        plant(self.db, board, mutate=mutate, reattached=reattached)
        return board

    def tearDown(self):
        if self.db is not None:
            self.db.close()
        if hasattr(self, '_tmp'):
            self._tmp.cleanup()

    def test_two_contracts_give_different_real_deliveries(self):
        empty = {'withdraw': ['pulse'], 'floor': {'b': 0}}
        reserve = {'withdraw': ['pulse'], 'floor': {'b': 2}}
        outcomes, paths = [], []
        self._tmp = TemporaryDirectory()
        for label, order in (('empty', empty), ('reserve', reserve)):
            path = Path(self._tmp.name) / f'{label}.sqlite'
            db = connect(str(path))
            board = _board(self.regression)
            try:
                plant(db, board)
                outcomes.append(run_order(db, board, order, event_id=label))
            finally:
                db.close()
            paths.append(path)
        for path in paths:
            self.assertTrue(replay(path)['verified'])
        empty_run, reserve_run = outcomes
        for outcome in outcomes:
            self.assertEqual(outcome['decision'], 'correction_written')
            self.assertEqual(outcome['version'], 5)
            self.assertEqual(outcome['mirror'],
                             {'uid': 'panel-one', 'version': 5, 'status': 'visible'})
        self.assertEqual(empty_run['levels'], {'a': 12, 'b': 0, 'c': 4, 'd': 3})
        self.assertEqual(empty_run['amounts'], {'prime': 4, 'reserve': 3})
        self.assertEqual(reserve_run['levels'], {'a': 12, 'b': 2, 'c': 2, 'd': 3})
        self.assertEqual(reserve_run['amounts'], {'prime': 2, 'reserve': 3})
        self.assertNotEqual(empty_run['levels'], reserve_run['levels'])

    def test_correction_reads_source_bodies_not_paper_amounts(self):
        board = self._ledger('moved', mutate={'reserve': {'lo': 4, 'hi': 4, 'observed': 4}})
        order = {'withdraw': ['pulse'], 'floor': {'b': 0}}
        result = run_order(self.db, board, order)
        self.assertEqual(result['decision'], 'correction_written')
        # The reserve step was really delivered with 4 at the source; the planner
        # must follow that and pick prime=3 over the paper ticket's prime=4.
        self.assertEqual(result['amounts'], {'prime': 3, 'reserve': 4})
        self.assertEqual(result['levels'], {'a': 12, 'b': 0, 'c': 3, 'd': 4})
        stored = json.loads(one(self.db, 'SELECT body FROM resource_versions '
                                       'WHERE version=5')['body'])
        self.assertEqual(stored['correction_of'], 'source-4')
        self.assertEqual(stored['level'], {'a': 12, 'b': 0, 'c': 3, 'd': 4})
        self.assertEqual(one(self.db, 'SELECT COUNT(*) c FROM step_corrections')['c'], 1)

    def test_no_route_leaves_head_and_cursor_untouched(self):
        board = self._ledger('stuck')
        before = one(self.db, "SELECT MAX(version) v FROM resource_versions")['v']
        cursor = one(self.db, "SELECT cursor FROM sync_sessions WHERE id='panel-session'")
        result = run_order(self.db, board, {'withdraw': ['pulse'], 'floor': {'b': 6}})
        self.assertEqual(result['decision'], 'no_complete_route')
        self.assertEqual(result['version'], before)
        self.assertEqual(one(self.db, "SELECT MAX(version) v FROM resource_versions")['v'],
                         before)
        self.assertEqual(one(self.db, "SELECT cursor FROM sync_sessions "
                                      "WHERE id='panel-session'")['cursor'], cursor['cursor'])
        self.assertEqual(one(self.db, 'SELECT COUNT(*) c FROM step_corrections')['c'], 0)

    def test_re_attached_uid_is_refused_without_moving_anything(self):
        board = self._ledger('reattached', reattached=True)
        result = run_order(self.db, board, {'withdraw': ['pulse'], 'floor': {'b': 0}})
        self.assertEqual(result['decision'], 'wrong_panel')
        self.assertEqual(result['original']['uid'], 'panel-two')
        self.assertEqual(one(self.db, "SELECT MAX(version) v FROM resource_versions")['v'], 6)
        self.assertEqual(one(self.db, 'SELECT version FROM mirror_entries '
                                      "WHERE consumer='panel-readout' AND name='panel'")['version'], 6)
        self.assertEqual(one(self.db, "SELECT cursor FROM sync_sessions "
                                      "WHERE id='panel-session'")['cursor'], 6)

    def test_native_replay_and_retry_keep_one_correction(self):
        board = self._ledger('retry')
        order = {'withdraw': ['pulse'], 'floor': {'b': 0}}
        first = run_order(self.db, board, order, event_id='once')
        again = run_order(self.db, board, order, event_id='once')
        self.assertEqual(first, again)
        self.assertEqual(one(self.db, 'SELECT COUNT(*) c FROM step_corrections')['c'], 1)
        self.assertEqual(one(self.db, 'SELECT COUNT(*) c FROM resource_versions')['c'], 5)
        changed = {'withdraw': ['pulse'], 'floor': {'b': 1}}
        conflict = run_order(self.db, board, changed, event_id='once')
        self.assertEqual(conflict['decision'], 'event_identity_conflict')
        self.assertTrue(replay(self.path)['verified'])

    def test_unrecognized_withdraw_is_refused(self):
        board = self._ledger('unknown')
        result = run_order(self.db, board, {'withdraw': ['ghost'], 'floor': {'b': 0}})
        self.assertEqual(result['decision'], 'unrecognized_step')
        self.assertEqual(one(self.db, "SELECT MAX(version) v FROM resource_versions")['v'], 4)

    def test_declared_line_must_match_source_and_fit_sixteen(self):
        board = self._ledger('declared')
        mismatched = run_order(self.db, board, {
            'withdraw': ['pulse'], 'floor': {'b': 0},
            'steps': [{'id': 'prime', 'from': 'b', 'to': 'c', 'lo': 2, 'hi': 6, 'observed': 6}]},
            event_id='declared-mismatch')
        self.assertEqual(mismatched['decision'], 'declared_steps_disagree_with_source')
        too_many = run_order(self.db, board, {
            'withdraw': ['pulse'], 'floor': {'b': 0},
            'steps': [{'id': f's{i}', 'from': 'a', 'to': 'b', 'lo': 0, 'hi': 1, 'observed': 0}
                      for i in range(17)]}, event_id='declared-too-many')
        self.assertEqual(too_many['decision'],
                         'at most 16 ordered steps are supported')
        self.assertEqual(one(self.db, "SELECT MAX(version) v FROM resource_versions")['v'], 4)

    def test_declared_regression_seats_all_replay(self):
        from watchcourt.step_correction import regression
        results = regression(self.fixture)
        expected = self.fixture['seats']
        for label, seat in expected.items():
            outcome = results['seats'][label]
            self.assertTrue(outcome['replay']['verified'], label)
            for key, value in seat['expect'].items():
                if key == 'before_version':
                    self.assertEqual(outcome['before']['head']['version'], value, label)
                elif key == 'after_version':
                    self.assertEqual(outcome['after']['head']['version'], value, label)
                elif key == 'cursor_after':
                    self.assertEqual(outcome['after']['cursor'], value, label)
                elif key == 'retry_same':
                    self.assertEqual(outcome['retried']['version'], outcome['version'], label)
                else:
                    self.assertEqual(outcome[key], value, label)

    def test_bounds_four_slots_thirty_two_cap_and_sixteen_steps(self):
        board = _board(self.regression)
        with self.assertRaises(ValueError):
            plan_correction({'a': 1, 'b': 1, 'c': 1, 'd': 1, 'e': 0},
                            [{'id': 's', 'from': 'a', 'to': 'b', 'lo': 0, 'hi': 1, 'observed': 0}],
                            8, {})
        with self.assertRaises(ValueError):
            plan_correction({'a': 33, 'b': 0, 'c': 0, 'd': 0},
                            [{'id': 's', 'from': 'a', 'to': 'b', 'lo': 0, 'hi': 1, 'observed': 0}],
                            32, {})
        with self.assertRaises(ValueError):
            plan_correction({'a': 1, 'b': 0, 'c': 0, 'd': 0},
                            [{'id': f's{i}', 'from': 'a', 'to': 'b', 'lo': 0, 'hi': 1,
                              'observed': 0} for i in range(17)], 32, {})
        # Sixteen ordered steps are accepted and replayed in order.
        plan = plan_correction(
            {'a': 16, 'b': 0, 'c': 0, 'd': 0},
            [{'id': f's{i}', 'from': 'a', 'to': 'b', 'lo': 0, 'hi': 1,
              'observed': 0} for i in range(16)], 32, {})
        self.assertEqual([r['id'] for r in plan['reached']], [f's{i}' for i in range(16)])

    def test_committed_head_and_mirror_are_the_recomputed_ones(self):
        board = self._ledger('commit')
        result = run_order(self.db, board, {'withdraw': ['pulse'], 'floor': {'b': 0}})
        self.assertEqual(result['decision'], 'correction_written')
        head = one(self.db, "SELECT id,uid,version FROM resource_versions "
                            'ORDER BY version DESC LIMIT 1')
        entry = one(self.db, "SELECT uid,version,status FROM mirror_entries "
                             "WHERE consumer='panel-readout' AND name='panel'")
        session = one(self.db, "SELECT cursor,status FROM sync_sessions "
                               "WHERE id='panel-session'")
        self.assertEqual(head['uid'], board['uid'])
        self.assertEqual(head['version'], 5)
        self.assertEqual(entry, {'uid': 'panel-one', 'version': 5, 'status': 'visible'})
        self.assertEqual(session, {'cursor': 5, 'status': 'trusted'})


if __name__ == '__main__':
    unittest.main()
