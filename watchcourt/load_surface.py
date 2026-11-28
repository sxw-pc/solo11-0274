"""Exercise signed Watch load measurements and the local setpoint receiver."""

import argparse
import json
import sqlite3
from contextlib import closing
from itertools import combinations_with_replacement, product
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import connect, replay, rows, run


def event(db, command, op, key, expected, **values):
    decision = run(db, command, dict(id=key, event_id=key, op=op, **values))['decision']
    assert decision == expected, (key, decision)
    return decision


def native(db, fixture, changed):
    entries = []
    for version, baseline in enumerate(fixture['readings'], 1):
        reading = dict(baseline)
        if changed and reading['name'] == 'C':
            reading.update(uid='node-c-new', target=5)
        name, uid = reading['name'], reading['uid']
        entries.append(dict(name=name, uid=uid))
        event(db, 'history', 'write', 'v-' + name, 'version_written', name=name,
              uid=uid, version=version, action='add', body=json.dumps(reading))
    event(db, 'mirror', 'start', 'session', 'sync_started', consumer='bench', resource='synthetic',
          snapshot='snapshot', version=len(entries))
    event(db, 'mirror', 'page', 'page', 'page_accepted', session='session', snapshot='snapshot',
          page=1, last_page=1, items=entries)
    event(db, 'mirror', 'finish', 'seal', 'snapshot_trusted', session='session')
    denied = []
    for original in fixture['readings']:
        name = original['name']
        [source] = rows(db, 'SELECT uid,body FROM resource_versions WHERE name=?', (name,))
        if original['uid'] != source['uid']:
            event(db, 'gate', 'intent', 'old-intent-' + name, 'intent_blocked', consumer='bench',
                  name=name, uid=original['uid'], action='sample', session='session')
            event(db, 'gate', 'prove', 'old-proof-' + name, 'observation_blocked', intent='old-intent-' + name)
            denied.append(event(db, 'gate', 'execute', 'old-read-' + name, 'execution_blocked',
                                intent='old-intent-' + name, proof='old-proof-' + name,
                                uid=original['uid'], result=json.dumps(original)))
        event(db, 'gate', 'intent', 'intent-' + name, 'intent_ready', consumer='bench',
              name=name, uid=source['uid'], action='sample', session='session')
        event(db, 'gate', 'prove', 'proof-' + name, 'observation_trusted', intent='intent-' + name)
        event(db, 'gate', 'execute', 'read-' + source['uid'], 'action_executed', intent='intent-' + name,
              proof='proof-' + name, uid=source['uid'], result=source['body'])
    receipts = rows(db, 'SELECT id,uid,result FROM execution_receipts ORDER BY id')
    samples = [dict(json.loads(row['result']), receipt=row['id']) for row in receipts]
    return sorted(samples, key=lambda row: row['name']), denied


def loss(samples, values):
    return sum(row['weight'] * abs(value - row['target']) for row, value in zip(samples, values))


def dominated(left, right):
    return left['queue'] <= right['queue'] and left['replicas'] <= right['replicas']


def within_replica_step(samples, values, maximum):
    for i, left in enumerate(samples):
        for j, right in enumerate(samples):
            if right['queue'] == left['queue'] and right['replicas'] == left['replicas'] + 1:
                if values[j] - values[i] > maximum:
                    return False
    return True


def monotone(samples, values):
    return all(not dominated(left, right) or values[i] <= values[j]
               for i, left in enumerate(samples) for j, right in enumerate(samples))


def install(path, samples, card, contract, levels, budget, step):
    values = card['values']
    cost = loss(samples, values)
    if card['source'] != [row['receipt'] for row in samples]:
        decision = 'stale_sample'
    elif len(values) != len(samples) or any(type(value) is not int or value < 0 or value >= levels for value in values):
        decision = 'bad_slots'
    elif not monotone(samples, values):
        decision = 'nonmonotone'
    elif not within_replica_step(samples, values, step):
        decision = 'replica_slew'
    elif contract == 'guard' and any(value < row['target'] for value, row in zip(values, samples)):
        decision = 'guard_floor'
    elif contract == 'maintenance' and cost > budget:
        decision = 'trim_budget'
    else:
        decision = 'surface_installed'
    with closing(sqlite3.connect(path)) as db, db:
        db.execute('CREATE TABLE surface(name TEXT PRIMARY KEY,value INTEGER,receipt TEXT)')
        if decision == 'surface_installed':
            db.executemany('INSERT INTO surface VALUES(?,?,?)',
                           [(row['name'], value, row['receipt']) for row, value in zip(samples, values)])
    with closing(sqlite3.connect(path)) as db:
        cold = list(db.execute('SELECT name,value,receipt FROM surface ORDER BY name'))
    return dict(decision=decision, proposed=values, loss=cost, cold=cold)


def audit(fixture, folder):
    result = {}
    old_ids = None
    for name, contract, changed, manual in (
        ('guard', 'guard', False, [8, 8, 8, 8]),
        ('maintenance', 'maintenance', False, [2, 6, 2, 6]),
        ('ordinary-no-slew', 'maintenance', False, [1, 6, 1, 6]),
        ('ordinary-wide', 'maintenance', False, None),
        ('ordinary-live', 'maintenance', False, None),
        ('changed-old', 'maintenance', True, [2, 6, 2, 6]),
        ('changed-new', 'maintenance', True, [5, 6, 5, 6]),
    ):
        ledger = folder / (name + '-native.sqlite')
        with closing(connect(ledger)) as db:
            samples, denied = native(db, fixture, changed)
        ids = [row['receipt'] for row in samples]
        if old_ids is None:
            old_ids = ids
        levels = fixture['levels']
        step = fixture['replica_step']
        if manual is None:
            # Even the exact optimum of the ordinary total-order fit is insufficient.
            candidates = combinations_with_replacement(range(levels), len(samples))
            feasible = (values for values in candidates if within_replica_step(samples, values, step))
            values = list(min(feasible, key=lambda values: (loss(samples, values), values)))
        else:
            values = manual
        if name in ('maintenance', 'changed-new', 'ordinary-no-slew'):
            candidates = (values for values in product(range(levels), repeat=len(samples))
                          if monotone(samples, values) and
                          (name == 'ordinary-no-slew' or within_replica_step(samples, values, step)))
            assert values == list(min(candidates, key=lambda values: (loss(samples, values), values)))
        budget = 100 if name == 'ordinary-wide' else fixture['maintenance_budget']
        card = dict(source=old_ids if name == 'changed-old' else ids, values=values)
        result[name] = dict(install(folder / (name + '-output.sqlite'), samples, card, contract, levels, budget, step),
                            native_replay=replay(ledger), denied=denied)
    assert result['guard']['cold'] == [(k, 8, r) for k, r in zip('ABCD', old_ids)]
    assert result['maintenance']['cold'] == [(k, v, r) for k, v, r in zip('ABCD', [2, 6, 2, 6], old_ids)]
    assert result['maintenance']['loss'] == 14
    assert result['ordinary-no-slew']['loss'] == 9
    assert result['ordinary-no-slew']['decision'] == 'replica_slew' and not result['ordinary-no-slew']['cold']
    assert result['ordinary-wide']['proposed'] == [2, 2, 2, 6] and result['ordinary-wide']['loss'] == 22
    assert len(result['ordinary-wide']['cold']) == 4
    assert result['ordinary-live']['decision'] == 'trim_budget' and not result['ordinary-live']['cold']
    assert result['changed-old']['decision'] == 'stale_sample' and not result['changed-old']['cold']
    assert result['changed-new']['denied'] == ['execution_blocked'] and result['changed-new']['loss'] == 5
    assert result['changed-new']['cold'][2] == ('C', 5, 'read-node-c-new')
    assert all(case['native_replay']['verified'] for case in result.values())
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('fixture', type=Path)
    args = parser.parse_args()
    with TemporaryDirectory() as directory:
        print(json.dumps(audit(json.loads(args.fixture.read_text()), Path(directory)), sort_keys=True))


if __name__ == '__main__':
    main()
