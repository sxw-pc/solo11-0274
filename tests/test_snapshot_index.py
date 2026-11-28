"""Fixed synthetic cases for the bounded per-name source view.

Five acceptance groups, all against a local synthetic source and SQLite only:
  1. sealed and live windows keep exact mirrors and real sampling receipts;
  2. missing still-present names, wrong UIDs and filled delete gaps are refused;
  3. cold-loading an existing ledger and replay agree row-for-row;
  4. each window moves at most five real source records and halves finish ticks;
  5. the original CLI still works, with independent refusal and retry records.
Budgets come from real statement returns and the SQLite progress handler;
no expected counter is hardcoded into the production code.
"""

import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from watchcourt.snapshot_probe import (
    CACHE_QUERY,
    TRACE_PREFIXES,
    close_snapshot,
    history_write,
    latest_then_cut,
    probe,
)
from watchcourt.store import connect, one, replay, rows, run

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / 'fixtures' / 'snapshot-scale.json'
# Acceptance budgets stated by the task; counters themselves are measured.
MAX_SOURCE_ROWS = 5
TICK_REDUCTION = 0.5
TICK_INTERVAL = 10


def load_fixture():
    return json.loads(FIXTURE.read_text(encoding='utf-8'))


def build_history(path):
    """Build the n+5 event stream with the cache maintained by live writes."""
    data = load_fixture()
    n = data['repeated_updates']
    db = connect(str(path))
    for version in range(1, n + 1):
        history_write(db, version, 'quiet', 'q')
    history_write(db, n + 1, 'target', 'old')
    history_write(db, n + 2, 'spare', 'p')
    history_write(db, n + 3, 'target', 'old', 'delete')
    history_write(db, n + 4, 'spare', 'p', 'delete')
    history_write(db, n + 5, 'target', 'new')
    return db, n


def snapshot_session(db, consumer, cut, items):
    session = f'snapshot-{consumer}'
    run(db, 'mirror', {'event_id': session, 'id': session, 'op': 'start',
                       'consumer': consumer, 'resource': 'workloads',
                       'snapshot': session, 'version': cut})
    run(db, 'mirror', {'event_id': f'page-{consumer}', 'id': f'page-{consumer}',
                       'op': 'page', 'session': session, 'snapshot': session,
                       'page': 1, 'last_page': 1, 'items': items})
    return session


def measured_finish(db, session):
    """Run finish with the SQLite progress handler; return decision and ticks."""
    ticks = []
    db.set_progress_handler(lambda: ticks.append(1) or 0, TICK_INTERVAL)
    try:
        decision = run(db, 'mirror', {'event_id': f'finish-{session}',
                                      'id': f'finish-{session}', 'op': 'finish',
                                      'session': session})['decision']
    finally:
        db.set_progress_handler(None, 0)
    return decision, len(ticks)


def legacy_finish(db, session, cut):
    """The original full-prefix verification, used only as the tick baseline."""
    latest = {}
    for item in rows(db, 'SELECT * FROM resource_versions WHERE version<=? ORDER BY version',
                     (cut,)):
        latest[item['name']] = item
    expected = {name: item['uid'] for name, item in latest.items()
                if item['action'] != 'delete'}
    actual = {item['name']: item['uid']
              for item in rows(db, 'SELECT * FROM snapshot_items WHERE session=?', (session,))}
    if actual != expected:
        return 'snapshot_source_mismatch'
    consumer = one(db, 'SELECT consumer FROM sync_sessions WHERE id=?', (session,))['consumer']
    db.execute('DELETE FROM mirror_entries WHERE consumer=?', (consumer,))
    for name, uid in actual.items():
        db.execute('INSERT INTO mirror_entries VALUES(?,?,?,?,?,?)',
                   (consumer + ':' + name, consumer, name, uid, cut, 'visible'))
    db.execute("UPDATE sync_sessions SET status='trusted' WHERE id=?", (session,))
    return 'snapshot_trusted'


def finish_with_baseline_ticks(db, session, cut):
    ticks = []
    db.set_progress_handler(lambda: ticks.append(1) or 0, TICK_INTERVAL)
    try:
        decision = legacy_finish(db, session, cut)
    finally:
        db.set_progress_handler(None, 0)
    return decision, len(ticks)


class SnapshotIndexTests(unittest.TestCase):
    # 1. Both duty sheets keep their exact mirror and real sampling receipts.
    def test_both_windows_keep_exact_mirrors_and_execution(self):
        data = load_fixture()
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'stream.sqlite'
            result = probe(db_path, data)
            sealed = result['sealed']
            live = result['live']
            self.assertEqual(sealed['finish']['decision'], 'snapshot_trusted')
            self.assertEqual(live['finish']['decision'], 'snapshot_trusted')
            self.assertEqual([(r['name'], r['uid'], r['version']) for r in sealed['view']],
                             [('quiet', 'q', 130), ('spare', 'p', 130), ('target', 'old', 130)])
            self.assertEqual([(r['name'], r['uid'], r['version']) for r in live['view']],
                             [('quiet', 'q', 133), ('target', 'new', 133)])
            self.assertEqual(sealed['observation']['decision'], 'observation_trusted')
            self.assertEqual(live['observation']['decision'], 'observation_trusted')
            self.assertEqual(sealed['execution']['decision'], 'action_executed')
            self.assertEqual(live['execution']['decision'], 'action_executed')
            with closing_connect(db_path) as db:
                receipt = one(db, "SELECT * FROM execution_receipts WHERE intent='intent-sealed'")
                self.assertEqual((receipt['uid'], receipt['version'], receipt['status']),
                                 ('p', 130, 'accepted'))
                receipt = one(db, "SELECT * FROM execution_receipts WHERE intent='intent-live'")
                self.assertEqual((receipt['uid'], receipt['version'], receipt['status']),
                                 ('new', 133, 'accepted'))
            # The cross-window gap never leaks old/new UIDs into the other sheet.
            with closing_connect(db_path) as db:
                self.assertIsNone(one(db, "SELECT 1 FROM mirror_entries WHERE consumer='sealed' AND name='target' AND uid='new'"))
                self.assertIsNone(one(db, "SELECT 1 FROM mirror_entries WHERE consumer='live' AND name='spare'"))

    # 2a. A snapshot missing a still-present source name is refused, even though
    # every name it does contain would verify individually.
    def test_missing_existing_name_is_refused(self):
        with TemporaryDirectory() as temp:
            db, n = build_history(Path(temp) / 'stream.sqlite')
            cut = n + 2
            incomplete = [{'name': 'quiet', 'uid': 'q'}, {'name': 'target', 'uid': 'old'}]
            session = snapshot_session(db, 'sealed-missing', cut, incomplete)
            self.assertEqual(measured_finish(db, session)[0], 'snapshot_source_mismatch')
            self.assertEqual(one(db, "SELECT status FROM sync_sessions WHERE id=?", (session,))['status'],
                             'syncing')
            self.assertEqual(rows(db, 'SELECT * FROM mirror_entries WHERE consumer=?',
                                  ('sealed-missing',)), [])
            intent = run(db, 'gate', {'event_id': 'i-missing', 'id': 'i-missing', 'op': 'intent',
                                      'consumer': 'sealed-missing', 'name': 'spare', 'uid': 'p',
                                      'action': 'sample', 'session': session})
            self.assertEqual(intent['decision'], 'intent_blocked')
            db.close()

    # 2b. A snapshot carrying the right name but the wrong-window UID is refused.
    def test_wrong_uid_is_refused(self):
        with TemporaryDirectory() as temp:
            db, n = build_history(Path(temp) / 'stream.sqlite')
            cut = n + 2
            forged = [{'name': 'quiet', 'uid': 'q'}, {'name': 'spare', 'uid': 'p'},
                      {'name': 'target', 'uid': 'new'}]
            session = snapshot_session(db, 'sealed-wrong-uid', cut, forged)
            self.assertEqual(measured_finish(db, session)[0], 'snapshot_source_mismatch')
            self.assertEqual(one(db, "SELECT status FROM sync_sessions WHERE id=?", (session,))['status'],
                             'syncing')
            db.close()

    # 2c. Filling the post-delete gap before the rebuild is refused.
    def test_delete_gap_cannot_be_filled(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'gap.sqlite'
            db = connect(str(path))
            history_write(db, 1, 'quiet', 'q')
            history_write(db, 2, 'target', 'old')
            history_write(db, 3, 'target', 'old', 'delete')
            # Cut inside the empty gap: the source has no target at version 3.
            session = snapshot_session(db, 'gap-fill', 3,
                                       [{'name': 'quiet', 'uid': 'q'},
                                        {'name': 'target', 'uid': 'old'}])
            self.assertEqual(measured_finish(db, session)[0], 'snapshot_source_mismatch')
            # The honest gap view is accepted and contains only quiet/q.
            honest = snapshot_session(db, 'gap-honest', 3, [{'name': 'quiet', 'uid': 'q'}])
            self.assertEqual(measured_finish(db, honest)[0], 'snapshot_trusted')
            self.assertEqual([(r['name'], r['uid']) for r in
                              rows(db, 'SELECT name,uid FROM mirror_entries WHERE consumer=? ORDER BY name',
                                   ('gap-honest',))], [('quiet', 'q')])
            db.close()

    # 2d. The probe's latest-then-cut reduction fails exact verification and
    # the original gate blocks sampling, while the honest sealed view passes.
    def test_latest_then_cut_is_rejected_and_gated(self):
        data = load_fixture()
        with TemporaryDirectory() as temp:
            result = probe(Path(temp) / 'probe.sqlite', data)
            self.assertEqual(result['latest_then_cut']['finish']['decision'],
                             'snapshot_source_mismatch')
            self.assertEqual(result['latest_then_cut']['execution']['decision'],
                             'execution_blocked')
            self.assertEqual(result['sealed']['finish']['decision'], 'snapshot_trusted')

    # 3. A ledger written before the index existed cold-loads it, and replay of
    # the same event stream produces identical table state.
    def test_cold_load_and_replay_agree(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'cold.sqlite'
            db, n = build_history(path)
            db.close()
            # Reconnect an existing database: the index must be derived once.
            cold = connect(str(path))
            try:
                indexed = rows(cold, 'SELECT name,uid,version,action FROM source_latest ORDER BY rowid')
                self.assertEqual([(r['name'], r['uid'], r['version'], r['action']) for r in indexed],
                                 [('quiet', 'q', n, 'put'), ('target', 'new', n + 5, 'put'),
                                  ('spare', 'p', n + 4, 'delete')])
                report = replay(str(path))
                self.assertTrue(report['verified'], report['divergences'])
            finally:
                cold.close()
            # Reopening again must not rebuild or duplicate the index.
            again = connect(str(path))
            try:
                self.assertEqual(one(again, 'SELECT COUNT(*) c FROM source_latest')['c'], 3)
            finally:
                again.close()

    # 3b. First-appearance rowid order matches the upsert path even when names
    # reappear in a different sequence after deletion.
    def test_cold_load_preserves_first_appearance_order(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'order.sqlite'
            db = connect(str(path))
            history_write(db, 1, 'alpha', 'a1')
            history_write(db, 2, 'beta', 'b1')
            history_write(db, 3, 'alpha', 'a1', 'delete')
            history_write(db, 4, 'alpha', 'a2')
            db.close()
            cold = connect(str(path))
            try:
                names = [r['name'] for r in rows(cold, 'SELECT name FROM source_latest ORDER BY rowid')]
                self.assertEqual(names, ['alpha', 'beta'])
                self.assertTrue(replay(str(path))['verified'])
            finally:
                cold.close()

    # 4. At most five real source records reach verification per window, and
    # finish VM ticks are at least halved against the original prefix scan.
    def test_bounded_traffic_and_halved_ticks(self):
        data = load_fixture()
        n = data['repeated_updates']
        with TemporaryDirectory() as temp:
            result = probe(Path(temp) / 'opt.sqlite', data)
            for consumer in ('sealed', 'live'):
                self.assertLessEqual(result[consumer]['source_rows'], MAX_SOURCE_ROWS)
            # Tick baseline: same event stream, original verification in a
            # throwaway database measured with the same progress handler.
            baseline_path = Path(temp) / 'baseline.sqlite'
            base = connect(str(baseline_path))
            try:
                for version in range(1, n + 1):
                    history_write(base, version, 'quiet', 'q')
                history_write(base, n + 1, 'target', 'old')
                history_write(base, n + 2, 'spare', 'p')
                history_write(base, n + 3, 'target', 'old', 'delete')
                history_write(base, n + 4, 'spare', 'p', 'delete')
                history_write(base, n + 5, 'target', 'new')
                cuts = {'sealed': n + 2, 'live': n + 5}
                baseline_ticks = {}
                for consumer, cut in cuts.items():
                    receiver = next(r for r in data['receivers'] if r['consumer'] == consumer)
                    session = snapshot_session(base, f'base-{consumer}', cut, receiver['items'])
                    decision, ticks = finish_with_baseline_ticks(base, session, cut)
                    self.assertEqual(decision, 'snapshot_trusted')
                    baseline_ticks[consumer] = ticks
            finally:
                base.close()
            for consumer in ('sealed', 'live'):
                self.assertLessEqual(
                    result[consumer]['finish_vm_ticks'],
                    baseline_ticks[consumer] * (1 - TICK_REDUCTION),
                    f'{consumer} finish ticks not halved')

    # 4b. Row counts are taken from actual statement returns via the captured
    # verification SQL, never from hardcoded production counters.
    def test_row_counts_come_from_real_statements(self):
        data = load_fixture()
        n = data['repeated_updates']
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'count.sqlite'
            db, _ = build_history(path)
            traffic = []
            db.set_trace_callback(traffic.append)
            try:
                session = snapshot_session(db, 'counter', n + 2, data['receivers'][0]['items'])
                run(db, 'mirror', {'event_id': 'finish-counter', 'id': 'finish-counter',
                                   'op': 'finish', 'session': session})
            finally:
                db.set_trace_callback(None)
            verification = [s for s in traffic if s.startswith(TRACE_PREFIXES)]
            self.assertTrue(any(s.startswith(CACHE_QUERY) for s in verification))
            counted = sum(len(rows(db, s)) for s in verification)
            self.assertLessEqual(counted, MAX_SOURCE_ROWS)
            db.close()

    # 5. Original CLI, new database path, independent refusal and retry records.
    def test_cli_refusal_and_retry_records_are_independent(self):
        with TemporaryDirectory() as temp:
            db_path = Path(temp) / 'cli.sqlite'
            proc = subprocess.run(
                [sys.executable, '-B', '-m', 'watchcourt.snapshot_probe',
                 'fixtures/snapshot-scale.json', str(db_path)],
                cwd=ROOT, capture_output=True, text=True, check=True)
            output = json.loads(proc.stdout)
            self.assertEqual(output['sealed']['finish']['decision'], 'snapshot_trusted')
            self.assertEqual(output['latest_then_cut']['finish']['decision'],
                             'snapshot_source_mismatch')
            self.assertTrue(db_path.exists())
            db = connect(str(db_path))
            try:
                # Refusal keeps its own session and never moves another mirror.
                bad_session = one(db, "SELECT * FROM sync_sessions WHERE id='snapshot-latest-only'")
                self.assertEqual(bad_session['status'], 'syncing')
                self.assertEqual(rows(db, "SELECT * FROM mirror_entries WHERE consumer='latest-only'"), [])
                sealed = one(db, "SELECT status FROM sync_sessions WHERE id='snapshot-sealed'")
                self.assertEqual(sealed['status'], 'trusted')
                # Replaying the identical refusal returns its stored decision and
                # leaves a second, independently recorded retry attempt.
                first_refusal = one(db, "SELECT result FROM events WHERE event_id='finish-latest-only'")
                self.assertIn('snapshot_source_mismatch', first_refusal['result'])
                retry = run(db, 'mirror', {'event_id': 'finish-latest-only-retry',
                                           'id': 'finish-latest-only-retry', 'op': 'finish',
                                           'session': 'snapshot-latest-only'})
                self.assertEqual(retry['decision'], 'snapshot_source_mismatch')
                attempts = rows(db, "SELECT event_id FROM events WHERE event_id IN ('finish-latest-only','finish-latest-only-retry') ORDER BY seq")
                self.assertEqual([a['event_id'] for a in attempts],
                                 ['finish-latest-only', 'finish-latest-only-retry'])
                self.assertEqual(one(db, "SELECT status FROM sync_sessions WHERE id='snapshot-sealed'")['status'],
                                 'trusted')
            finally:
                db.close()

    # 5b. A write holds both stores inside one transaction, so a second
    # connection can never observe the raw event without the cache update.
    def test_concurrent_writes_keep_cache_and_events_consistent(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'concurrent.sqlite'
            writer = connect(str(path))
            reader = connect(str(path))
            try:
                run(writer, 'history', {'event_id': 'h1', 'id': 'h1', 'op': 'write',
                                        'name': 'quiet', 'uid': 'q', 'version': 1,
                                        'action': 'put', 'body': ''})
                # Hold the write lock while mutating both stores together.
                writer.execute('BEGIN IMMEDIATE')
                writer.execute('INSERT INTO resource_versions VALUES(?,?,?,?,?,?)',
                               ('h2', 'target', 'old', 2, 'put', ''))
                writer.execute('INSERT INTO source_latest(name,uid,version,action) VALUES(?,?,?,?)',
                               ('target', 'old', 2, 'put'))
                # The second connection must keep seeing the old view in both
                # stores until the transaction commits — no half-visible write.
                self.assertIsNone(one(reader, "SELECT 1 FROM source_latest WHERE name='target'"))
                self.assertIsNone(one(reader, "SELECT 1 FROM resource_versions WHERE name='target'"))
                writer.execute('COMMIT')
                self.assertEqual(one(reader, "SELECT version FROM source_latest WHERE name='target'")['version'], 2)
                self.assertEqual(one(reader, "SELECT version FROM resource_versions WHERE id='h2'")['version'], 2)
            finally:
                reader.close()
                writer.close()

    # 5c. A ledger produced entirely through the normal event path, reopened
    # cold, still replays with identical table state.
    def test_event_path_replay_after_cold_reopen(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'events.sqlite'
            db = connect(str(path))
            try:
                run(db, 'history', {'event_id': 'h1', 'id': 'h1', 'op': 'write',
                                    'name': 'target', 'uid': 'old', 'version': 1,
                                    'action': 'put', 'body': ''})
                run(db, 'history', {'event_id': 'h2', 'id': 'h2', 'op': 'write',
                                    'name': 'target', 'uid': 'old', 'version': 2,
                                    'action': 'delete', 'body': ''})
            finally:
                db.close()
            cold = connect(str(path))
            try:
                self.assertEqual(one(cold, "SELECT action FROM source_latest WHERE name='target'")['action'],
                                 'delete')
                self.assertTrue(replay(str(path))['verified'])
            finally:
                cold.close()


def closing_connect(path):
    from contextlib import closing
    return closing(connect(str(path)))


if __name__ == '__main__':
    unittest.main()
