"""Run synthetic reconcile gate profiles and verify on-device pairwise coverage."""

import argparse
import json
import sqlite3
from contextlib import closing
from itertools import combinations
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import connect, replay, rows, run


def event(db, command, key, op, expected, **values):
    result = run(db, command, dict(id=key, event_id=key, op=op, **values))['decision']
    assert result == expected, (key, result)


def native(db, fixture, changed):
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


AXIS_PAIRS = tuple(combinations(range(4), 2))
REQUIRED = {(left, right, a+b) for left, right in AXIS_PAIRS for a in '01' for b in '01'}


def pairs(profile):
    return {(left,right,profile[left]+profile[right]) for left,right in AXIS_PAIRS}


def greedy(facts, anchor):
    covered = pairs(anchor)
    selected = [anchor]
    while covered != REQUIRED:
        choice = min(facts.keys() - set(selected), key=lambda row: (-len(pairs(row) - covered), -sum(a != b for a,b in zip(row,anchor)), row))
        covered.update(pairs(choice))
        selected.append(choice)
    for row in selected[:0:-1]:
        candidate = [profile for profile in selected if profile != row]
        if set.union(*(pairs(profile) for profile in candidate)) == REQUIRED:
            selected = candidate
    return selected


def publish(path, facts, anchor, plan, slots, interlock):
    missing = sorted(REQUIRED - set.union(set(), *(pairs(row) for row in plan)))
    stale = sorted(set(plan) - facts.keys())
    if stale:
        decision = 'stale_profile'
    elif not plan or plan[0] != anchor:
        decision = 'invalid_anchor'
    elif interlock and any(profile.count('1') > 1 for profile in plan[1:]):
        decision = 'relay_interlock'
    elif missing or len(plan) != len(set(plan)):
        decision = 'invalid_coverage'
    elif len(plan) > slots:
        decision = 'suite_slots_exhausted'
    else:
        decision = 'suite_written'
    with closing(sqlite3.connect(path)) as device:
        with device:
            device.execute('CREATE TABLE suite(ord INTEGER,profile TEXT,receipt TEXT)')
            if decision == 'suite_written':
                device.executemany('INSERT INTO suite VALUES(?,?,?)',
                                   [(index,row,facts[row]) for index,row in enumerate(plan)])
    with closing(sqlite3.connect(path)) as cold:
        read_back = [tuple(row) for row in cold.execute('SELECT profile,receipt FROM suite ORDER BY ord')]
    return dict(decision=decision, plan=plan, cold=read_back, missing=missing, stale=stale)


def audit(fixture, directory):
    result = {}
    for label, anchor, paper, slots, changed, interlock in (
        ('shutdown','0000',fixture['shutdown'],5,False,False),
        ('exercise','1111',fixture['exercise'],5,False,True),
        ('ordinary-wide','0000',None,6,False,False),
        ('ordinary-device','0000',None,5,False,False),
        ('two-relays', '1111', ['1111','0011','0101','1001','1110'],5,False,True),
        ('wrong-anchor', '1111', fixture['shutdown'],5,False,True),
        ('source-changed','0000',fixture['shutdown'],5,True,False),
    ):
        ledger = directory / f'{label}-native.sqlite'
        with closing(connect(ledger)) as db:
            facts = native(db,fixture,changed)
        entry = publish(directory / f'{label}-output.sqlite', facts, anchor,
                        greedy(facts,anchor) if paper is None else paper, slots, interlock)
        entry.update(replay=replay(ledger), actual_receipt=facts.get('0011'))
        result[label]=entry
    assert result['shutdown']['cold'] == [(row,'read-'+row) for row in ('0000','0011','0101','1001','1110')]
    assert result['exercise']['cold'] == [(row,'read-'+row) for row in ('1111','0001','0010','0100','1000')]
    assert result['ordinary-wide']['cold'] == [(row,'read-'+row) for row in ('0000','1111','0011','1100','0101','1010')]
    assert result['ordinary-device']['plan'] == result['ordinary-wide']['plan']
    assert result['ordinary-device']['decision'] == 'suite_slots_exhausted' and not result['ordinary-device']['missing']
    assert result['source-changed']['decision'] == 'stale_profile' and result['source-changed']['stale'] == ['0011']
    assert result['shutdown']['actual_receipt'] == 'read-0011' and result['source-changed']['actual_receipt'] is None
    assert result['two-relays']['decision'] == 'relay_interlock' and result['two-relays']['cold'] == []
    assert result['wrong-anchor']['decision'] == 'invalid_anchor' and result['wrong-anchor']['cold'] == []
    assert result['ordinary-device']['cold'] == result['source-changed']['cold'] == []
    assert all(value['replay']['verified'] for value in result.values())
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('fixture', type=Path)
    fixture = json.loads(parser.parse_args().fixture.read_text(encoding='utf-8-sig'))
    with TemporaryDirectory() as folder:
        print(json.dumps(audit(fixture,Path(folder)), sort_keys=True))


if __name__ == '__main__':
    main()
