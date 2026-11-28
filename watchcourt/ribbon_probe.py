"""Exercise actual range commands against independently replayed Watch mirrors."""

import argparse
import json
import sqlite3
from collections import Counter
from contextlib import closing
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import connect, replay, rows, run


def event(db, command, key, op, decision, **fields):
    got = run(db, command, dict(id=key, event_id=key, op=op, **fields))['decision']
    assert got == decision, (key, got)


def version(db, slot, code, rev):
    key = f'v{rev}'
    event(db, 'history', key, 'write', 'version_written', version=rev,
          name=f'light-{slot:03}', uid=f'uid-{slot}', action='put', body=code)
    event(db, 'history', 'feed-' + key, 'deliver', 'event_delivered', version=rev,
          resource_version=key, consumer='ribbon', resource='lights')
    return key


def native(db, fixture, changed):
    for index, code in enumerate(fixture['target']):
        version(db, index, code, index + 1)
    event(db, 'mirror', 'session', 'start', 'sync_started', consumer='ribbon',
          resource='lights', snapshot='trusted', version=len(fixture['target']))
    event(db, 'mirror', 'page', 'page', 'page_accepted', session='session',
          snapshot='trusted', page=1, last_page=1,
          items=[dict(name=f'light-{i:03}', uid=f'uid-{i}') for i in range(len(fixture['target']))])
    event(db, 'mirror', 'finish', 'finish', 'snapshot_trusted', session='session')
    if changed:
        index, code = fixture['replace']
        key = version(db, index, code, len(fixture['target']) + 1)
        event(db, 'mirror', 'new-light', 'apply', 'mirror_advanced', session='session', resource_version=key)
    facts = rows(db, """
        SELECT h.id, h.body FROM mirror_entries m JOIN resource_versions h
          ON h.name=m.name AND h.uid=m.uid AND h.version=(
            SELECT MAX(p.version) FROM resource_versions p
            WHERE p.name=m.name AND p.uid=m.uid AND p.version<=m.version)
        WHERE m.consumer='ribbon' AND m.status='visible' ORDER BY m.name
    """)
    return ''.join(row['body'] for row in facts), [row['id'] for row in facts]


def runs(target):
    out = []
    left = 0
    for code, is_same in groupby(target):
        right = left + len(list(is_same))
        out.append([left, right, code])
        left = right
    return out


def ordinary_background(target):
    counts = Counter(target)
    base = min(counts, key=lambda code: (-counts[code], code))
    return [[0, len(target), base], *(entry for entry in runs(target) if entry[2] != base)]


def publish(path, target, source, program, limit, live):
    cells = ['.'] * len(target)
    trace = []
    decision = 'installed'
    for left, right, code in program:
        if not 0 <= left < right <= len(cells):
            decision = 'invalid_range'
            break
        if live and any(actual != '.' or wanted != code for actual, wanted in zip(cells[left:right], target[left:right])):
            decision = 'live_false_signal'
            break
        cells[left:right] = [code] * (right - left)
        trace.append(''.join(cells))
    if decision == 'installed' and ''.join(cells) != target:
        decision = 'wrong_final_ribbon'
    if decision == 'installed' and len(program) > limit:
        decision = 'command_slots_exhausted'
    with closing(sqlite3.connect(path)) as board:
        with board:
            board.execute('CREATE TABLE frame(n INTEGER, command TEXT, state TEXT)')
            board.execute('CREATE TABLE release(state TEXT, source TEXT)')
            if decision == 'installed':
                board.executemany('INSERT INTO frame VALUES(?,?,?)',
                                  [(i, json.dumps(command), frame)
                                   for i, (command, frame) in enumerate(zip(program, trace), 1)])
                board.execute('INSERT INTO release VALUES(?,?)', (trace[-1], json.dumps(source)))
    with closing(sqlite3.connect(path)) as cold:
        frames = [(json.loads(command), state) for command, state in cold.execute('SELECT command,state FROM frame ORDER BY n')]
        released = [(state, json.loads(basis)) for state, basis in cold.execute('SELECT state,source FROM release')]
    return dict(decision=decision, attempted=program, frames=frames, released=released)


def audit(fixture, directory):
    results = {}
    for label, selector, limit, live, changed in (
        ('isolated', lambda _: fixture['isolated'], 5, False, False),
        ('live', lambda _: fixture['live'], 9, True, False),
        ('ordinary-wide', ordinary_background, 7, False, False),
        ('ordinary-narrow', ordinary_background, 5, False, False),
        ('overlay-on-live', lambda _: fixture['isolated'], 9, True, False),
        ('changed-source', lambda _: fixture['isolated'], 5, False, True),
    ):
        ledger = directory / f'{label}-native.sqlite'
        with closing(connect(ledger)) as db:
            target, source = native(db, fixture, changed)
        entry = publish(directory / f'{label}-panel.sqlite', target, source, selector(target), limit, live)
        entry.update(replay=replay(ledger), target=target, source=source)
        results[label] = entry
    assert results['isolated']['frames'] == list(zip(fixture['isolated'],
            ['aaaaaaaaa', 'abbbaaaaa', 'abcbaaaaa', 'abcbaddda', 'abcbadeda']))
    assert results['live']['frames'] == list(zip(fixture['live'],
            ['a........', 'ab.......', 'abc......', 'abcb.....', 'abcba....',
             'abcbad...', 'abcbade..', 'abcbaded.', 'abcbadeda']))
    assert results['isolated']['released'] == results['live']['released'] == results['ordinary-wide']['released']
    assert len(results['ordinary-wide']['frames']) == 7
    assert results['ordinary-wide']['attempted'] == results['ordinary-narrow']['attempted']
    assert results['ordinary-narrow']['decision'] == 'command_slots_exhausted'
    assert results['overlay-on-live']['decision'] == 'live_false_signal'
    assert results['changed-source']['decision'] == 'wrong_final_ribbon'
    assert results['changed-source']['target'] == 'abcbfdeda' and results['changed-source']['source'][4] == 'v10'
    assert all(not results[key]['released'] and not results[key]['frames']
               for key in ('ordinary-narrow', 'overlay-on-live', 'changed-source'))
    assert all(value['replay']['verified'] for value in results.values())
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('fixture', type=Path)
    fixture = json.loads(parser.parse_args().fixture.read_text(encoding='utf-8-sig'))
    with TemporaryDirectory() as destination:
        print(json.dumps(audit(fixture, Path(destination)), sort_keys=True))


if __name__ == '__main__':
    main()
