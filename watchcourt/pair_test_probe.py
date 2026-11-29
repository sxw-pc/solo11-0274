"""Run synthetic reconcile gate profiles and verify on-device pairwise coverage."""

import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from .reconcile_pairs import (
    AXIS_PAIRS,
    REQUIRED,
    decide,
    greedy,
    pairs,
    solve,
)
from .store import connect, replay, rows, run

# Re-exported for callers importing the combinatorial helpers from the probe.
__all__ = ['AXIS_PAIRS', 'REQUIRED', 'decide', 'greedy', 'pairs', 'solve',
           'native', 'publish', 'audit', 'event']


def event(db, command, key, op, expected, **values):
    result = run(db, command, dict(id=key, event_id=key, op=op, **values))['decision']
    assert result == expected, (key, result)


def native(db, fixture, changed):
    """Drive history/mirror/gate for real; return profile -> accepted receipt id."""
    for rev, profile in enumerate(fixture['profiles'], 1):
        original_uid = 'uid-' + profile
        written_uid = original_uid + '-next' if changed and profile == fixture['changed'] else original_uid
        event(db, 'history', 'source-' + profile, 'write', 'version_written',
              name='profile-' + profile, uid=written_uid, version=rev, action='put', body=profile)
    event(db, 'mirror', 'session', 'start', 'sync_started', consumer='checker',
          resource='fixture-grid', snapshot='start-grid', version=len(fixture['profiles']))
    event(db, 'mirror', 'page', 'page', 'page_accepted', session='session', snapshot='start-grid',
          page=1,last_page=1,items=[dict(name=row['name'],uid=row['uid']) for row in
              rows(db,'SELECT name,uid FROM resource_versions ORDER BY version')])
    event(db, 'mirror', 'trusted', 'finish', 'snapshot_trusted', session='session')
    for profile in fixture['profiles']:
        allowed = not changed or profile != fixture['changed']
        event(db, 'gate', 'intent-' + profile, 'intent', 'intent_ready' if allowed else 'intent_blocked',
              consumer='checker',name='profile-' + profile,uid='uid-' + profile,
              session='session',action='dry-check')
        event(db, 'gate', 'proof-' + profile, 'prove', 'observation_trusted' if allowed else 'observation_blocked',
              intent='intent-' + profile)
        event(db, 'gate', 'read-' + profile, 'execute', 'action_executed' if allowed else 'execution_blocked',
              intent='intent-' + profile, proof='proof-' + profile, uid='uid-' + profile, result='checked')
    return {row['name'][8:]: row['id'] for row in rows(db,"""
        SELECT i.name,r.id FROM execution_receipts r JOIN reconcile_intents i ON i.id=r.intent
        WHERE r.status='accepted' AND i.action='dry-check' ORDER BY i.name
    """)}


def publish(path, facts, anchor, plan, slots, interlock):
    """Cold device rack: no partial cold artifact survives a rejection."""
    stale = sorted(set(plan) - set(facts))
    missing_cells = sorted(REQUIRED - set.union(set(), *(pairs(row) for row in plan)))
    decision = decide(facts, anchor, plan, slots, interlock)
    with closing(sqlite3.connect(path)) as device:
        with device:
            device.execute('CREATE TABLE suite(ord INTEGER,profile TEXT,receipt TEXT)')
            if decision == 'suite_written':
                device.executemany('INSERT INTO suite VALUES(?,?,?)',
                                   [(index,row,facts[row]) for index,row in enumerate(plan)])
    with closing(sqlite3.connect(path)) as cold:
        read_back = [tuple(row) for row in cold.execute('SELECT profile,receipt FROM suite ORDER BY ord')]
    return dict(decision=decision, plan=plan, cold=read_back, missing=missing_cells, stale=stale)


def _cold(rows_back):
    return [(row, 'read-' + row) for row in rows_back]


def audit(fixture, directory):
    """Every scenario gets its own native ledger and its own cold output rack."""
    result = {}
    native_facts = {}
    scenarios = (
        # label, anchor, paper plan or None for heuristic, slots, changed uid, interlock
        ('shutdown', '0000', fixture['shutdown'], 5, False, False),
        ('exercise', '1111', fixture['exercise'], 5, False, True),
        ('ordinary-wide', '0000', None, 6, False, False),
        ('ordinary-device', '0000', None, 5, False, False),
        ('two-relays', '1111', ['1111', '0011', '0101', '1001', '1110'], 5, False, True),
        ('swapped-shutdown-paper', '1111', fixture['shutdown'], 5, False, True),
        ('swapped-exercise-paper', '0000', fixture['exercise'], 5, False, False),
        ('source-changed', '0000', None, 5, True, False),
    )
    for label, anchor, paper, slots, changed, interlock in scenarios:
        ledger = directory / f'{label}-native.sqlite'
        with closing(connect(ledger)) as db:
            facts = native(db, fixture, changed)
        native_facts[label] = facts
        if paper is None:
            if label == 'source-changed':
                # Old UID no longer trusted: the canonical suite must be
                # recomputed from real receipts; a stale plan is never reused.
                plan = solve(facts, anchor, slots, interlock)
            else:
                plan = greedy(facts, anchor)
        else:
            plan = paper
        entry = publish(directory / f'{label}-output.sqlite', facts, anchor,
                        plan, slots, interlock)
        entry.update(replay=replay(ledger),
                     actual_receipt=facts.get('0011'),
                     recomputed=solve(facts, anchor, slots, interlock))
        result[label] = entry

    # --- dual authorizations: five real receipts each, all 24 cells covered.
    assert result['shutdown']['decision'] == 'suite_written'
    assert result['shutdown']['cold'] == _cold(('0000', '0011', '0101', '1001', '1110'))
    assert result['exercise']['decision'] == 'suite_written'
    assert result['exercise']['cold'] == _cold(('1111', '0001', '0010', '0100', '1000'))
    assert not result['shutdown']['missing'] and not result['exercise']['missing']

    # --- swapped authorizations cannot pass the physical rack.
    assert result['two-relays']['decision'] == 'relay_interlock'
    assert result['two-relays']['cold'] == []
    assert result['swapped-shutdown-paper']['decision'] == 'invalid_anchor'
    assert result['swapped-shutdown-paper']['cold'] == []
    assert result['swapped-exercise-paper']['decision'] == 'invalid_anchor'
    assert result['swapped-exercise-paper']['cold'] == []

    # --- ordinary heuristic suite: six irredundant real runs.
    wide_plan = ['0000', '1111', '0011', '1100', '0101', '1010']
    assert result['ordinary-wide']['cold'] == _cold(wide_plan)
    assert result['ordinary-device']['plan'] == wide_plan
    assert result['ordinary-device']['decision'] == 'suite_slots_exhausted'
    assert not result['ordinary-device']['missing']
    assert result['ordinary-device']['cold'] == []

    # --- UID changed at the real write source: real native block, cold empty,
    #     and the canonical answer recomputed (or explicitly no solution).
    changed_entry = result['source-changed']
    assert changed_entry['decision'] == 'suite_written'
    assert changed_entry['actual_receipt'] is None
    assert '0011' not in native_facts['source-changed']
    assert changed_entry['cold'] and all(profile != '0011'
                                         for profile, _receipt in changed_entry['cold'])
    assert changed_entry['recomputed'] == changed_entry['plan']
    assert changed_entry['plan'] != fixture['shutdown']
    assert result['shutdown']['actual_receipt'] == 'read-0011'

    # --- every rejection keeps the cold rack empty; replay stays deterministic.
    for label, entry in result.items():
        if entry['decision'] != 'suite_written':
            assert entry['cold'] == [], label
        assert entry['replay']['verified'], label
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('fixture', type=Path)
    fixture = json.loads(parser.parse_args().fixture.read_text(encoding='utf-8-sig'))
    with TemporaryDirectory() as folder:
        print(json.dumps(audit(fixture,Path(folder)), sort_keys=True))


if __name__ == '__main__':
    main()
