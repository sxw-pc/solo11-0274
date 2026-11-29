"""Exercise actual range commands against independently replayed Watch mirrors.

Two authorization contracts share one target ribbon:

``isolated``
    A maintenance bay may rewrite cells while programming, but a transient
    ribbon only lives in the isolated library and is published after the whole
    band completes.  The cheapest real band is the strange-printer minimum:
    overprinting lets a wide write survive underneath a later nested write.

``live``
    Every displayed cell is immediately comparable, so no lit cell may be
    rewritten and no beat may expose a value that differs from the mirror.
    Cells become visible once, in place, which makes the number of target runs
    the hard minimum.

``ordinary_background`` keeps the conventional plan (most frequent colour as
background, then each non-background run) so the seven-beat sample stays
reproducible.  ``minimum_plan`` is the optimizing planner used by the narrow
five-slot bay; ties are broken by the lexicographically first ordered
``(start, end, state)`` list.
"""

import argparse
import json
import sqlite3
from collections import Counter
from contextlib import closing
from functools import lru_cache
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import connect, replay, rows, run

MAX_CELLS = 80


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
    """Rebuild the trusted mirror from native history and mirror events."""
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
        SELECT h.id, h.uid, h.version, h.body FROM mirror_entries m JOIN resource_versions h
          ON h.name=m.name AND h.uid=m.uid AND h.version=(
            SELECT MAX(p.version) FROM resource_versions p
            WHERE p.name=m.name AND p.uid=m.uid AND p.version<=m.version)
        WHERE m.consumer='ribbon' AND m.status='visible' ORDER BY m.name
    """)
    ribbon = ''.join(row['body'] for row in facts)
    source = [dict(id=row['id'], uid=row['uid'], version=row['version']) for row in facts]
    return ribbon, source


def runs(target):
    out = []
    left = 0
    for code, is_same in groupby(target):
        right = left + len(list(is_same))
        out.append([left, right, code])
        left = right
    return out


def ordinary_background(target):
    """Conventional plan: dominant colour铺底, then every other run exactly."""
    counts = Counter(target)
    base = min(counts, key=lambda code: (-counts[code], code))
    return [[0, len(target), base], *(entry for entry in runs(target) if entry[2] != base)]


def _printer_table(codes):
    """Strange-printer minimum turns for the run-compressed ribbon."""
    size = len(codes)
    table = [[0] * size for _ in range(size)]
    for i in range(size):
        table[i][i] = 1
    for width in range(2, size + 1):
        for i in range(size - width + 1):
            j = i + width - 1
            best = table[i][j - 1] + 1
            for k in range(i, j):
                if codes[k] == codes[j]:
                    middle = table[k + 1][j - 1] if k + 1 <= j - 1 else 0
                    candidate = table[i][k] + middle
                    if candidate < best:
                        best = candidate
            table[i][j] = best
    return table


def minimum_plan(target):
    """Cheapest isolated band, ties resolved by the first ordered command list.

    Returns ``(cost, plan)`` where ``plan`` is a list of ``[start, end, state]``
    half-open range commands in execution order.
    """
    if not isinstance(target, str):
        raise ValueError('target must be a string of one-cell states')
    if len(target) > MAX_CELLS:
        raise ValueError(f'target exceeds {MAX_CELLS} cells')
    if not target:
        return 0, []
    if any(not code for code in target):
        raise ValueError('states must be non-empty')

    starts, codes = [], []
    for index, code in enumerate(target):
        if index == 0 or code != target[index - 1]:
            starts.append(index)
            codes.append(code)
    ends = starts[1:] + [len(target)]
    reduced = ''.join(codes)
    table = _printer_table(reduced)
    cost = table[0][len(reduced) - 1]

    @lru_cache(maxsize=None)
    def solve(i, j):
        if i > j:
            return ()
        if i == j:
            return ((i, i + 1, reduced[i]),)
        candidates = []
        if table[i][j - 1] + 1 == table[i][j]:
            candidates.append(solve(i, j - 1) + ((j, j + 1, reduced[j]),))
        for k in range(i, j):
            if reduced[k] != reduced[j]:
                continue
            middle = table[k + 1][j - 1] if k + 1 <= j - 1 else 0
            if table[i][k] + middle != table[i][j]:
                continue
            left = solve(i, k)
            nested = solve(k + 1, j - 1) if k + 1 <= j - 1 else ()
            for index, beat in enumerate(left):
                if beat[0] <= k < beat[1] and beat[2] == reduced[j]:
                    extended = (beat[0], j + 1, beat[2])
                    candidates.append(left[:index] + (extended,) + left[index + 1:] + nested)
        if not candidates:
            raise RuntimeError(f'no optimal decomposition for {i}:{j}')
        return min(candidates)

    program = solve(0, len(reduced) - 1)
    if len(program) != cost:
        raise RuntimeError(f'planner produced {len(program)} beats for a {cost}-beat optimum')
    plan = [[starts[left], ends[right - 1], code] for left, right, code in program]
    return cost, plan


def _command(entry):
    if not isinstance(entry, (list, tuple)) or len(entry) != 3:
        return None
    left, right, code = entry
    if isinstance(left, bool) or isinstance(right, bool):
        return None
    if not isinstance(left, int) or not isinstance(right, int):
        return None
    if not isinstance(code, str) or not code:
        return None
    return left, right, code


def publish(path, target, source, program, limit, live):
    """Run a band in the isolated panel and publish only a complete ribbon."""
    cells = ['.'] * len(target)
    trace = []
    attempted = [list(entry) if isinstance(entry, (list, tuple)) else entry for entry in program]
    decision = 'installed'
    for entry in program:
        command = _command(entry)
        if command is None:
            decision = 'invalid_command'
            break
        left, right, code = command
        if not 0 <= left < right <= len(cells):
            decision = 'invalid_range'
            break
        if live and any(actual != '.' or wanted != code
                        for actual, wanted in zip(cells[left:right], target[left:right])):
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
                                   for i, (command, frame) in enumerate(zip(attempted, trace), 1)])
                board.execute('INSERT INTO release VALUES(?,?)', (trace[-1], json.dumps(source)))
    with closing(sqlite3.connect(path)) as cold:
        frames = [(json.loads(command), state)
                  for command, state in cold.execute('SELECT command,state FROM frame ORDER BY n')]
        released = [(state, json.loads(basis))
                    for state, basis in cold.execute('SELECT state,source FROM release')]
    return dict(decision=decision, attempted=attempted, frames=frames, released=released)


def audit(fixture, directory):
    results = {}
    target = fixture['target']
    for label, selector, limit, live, changed in (
        ('isolated', lambda _: fixture['isolated'], 5, False, False),
        ('live', lambda _: fixture['live'], 9, True, False),
        ('ordinary-wide', ordinary_background, 7, False, False),
        ('ordinary-narrow', ordinary_background, 5, False, False),
        ('overlay-on-live', lambda _: fixture['isolated'], 9, True, False),
        ('changed-source', lambda _: fixture['isolated'], 5, False, True),
        ('optimized-narrow', lambda ribbon: minimum_plan(ribbon)[1], 5, False, False),
        ('optimized-changed', lambda ribbon: minimum_plan(ribbon)[1], 6, False, True),
    ):
        ledger = directory / f'{label}-native.sqlite'
        with closing(connect(ledger)) as db:
            ribbon, source = native(db, fixture, changed)
        entry = publish(directory / f'{label}-panel.sqlite', ribbon, source,
                        selector(ribbon), limit, live)
        entry.update(replay=replay(ledger), target=ribbon, source=source)
        results[label] = entry

    # The planner rediscovers the fixture's fixed optimal band.
    assert minimum_plan(target) == (len(fixture['isolated']), fixture['isolated'])
    assert minimum_plan(target)[1] == fixture['isolated']

    # Both contracts reproduce the same case at their own minimum beat count.
    assert results['isolated']['frames'] == list(zip(fixture['isolated'],
            ['aaaaaaaaa', 'abbbaaaaa', 'abcbaaaaa', 'abcbaddda', 'abcbadeda']))
    assert results['live']['frames'] == list(zip(fixture['live'],
            ['a........', 'ab.......', 'abc......', 'abcb.....', 'abcba....',
             'abcbad...', 'abcbade..', 'abcbaded.', 'abcbadeda']))
    assert fixture['live'] == runs(target)
    isolated_cold = [state for _, state in results['isolated']['frames']]
    live_cold = [state for _, state in results['live']['frames']]
    assert len(isolated_cold) == minimum_plan(target)[0] == 5
    assert len(live_cold) == len(runs(target)) == 9
    assert isolated_cold[0] != live_cold[0]

    # A complete ribbon releases the same final state and the same true source
    # evidence under every successful contract.
    assert results['isolated']['released'] == results['live']['released'] == results['ordinary-wide']['released']
    assert results['optimized-narrow']['released'] == results['isolated']['released']
    for index, evidence in enumerate(results['isolated']['source']):
        assert evidence == {'id': f'v{index + 1}', 'uid': f'uid-{index}', 'version': index + 1}

    # The conventional seven-beat band stays reproducible, and its stale shape
    # still cannot fit the five-slot bay.
    assert len(results['ordinary-wide']['frames']) == 7
    assert results['ordinary-wide']['attempted'] == results['ordinary-narrow']['attempted']
    assert results['ordinary-narrow']['decision'] == 'command_slots_exhausted'

    # The optimizing path genuinely installs the five-beat band in five slots.
    assert results['optimized-narrow']['decision'] == 'installed'
    assert results['optimized-narrow']['attempted'] == fixture['isolated']
    assert len(results['optimized-narrow']['frames']) == 5

    # Live authorization rejects an isolated band that rewrites lit cells.
    assert results['overlay-on-live']['decision'] == 'live_false_signal'

    # A changed source cell enters a new plan; the stale band is rejected.
    assert results['changed-source']['decision'] == 'wrong_final_ribbon'
    assert results['changed-source']['target'] == 'abcbfdeda'
    assert results['changed-source']['source'][4] == {'id': 'v10', 'uid': 'uid-4', 'version': 10}
    assert results['optimized-changed']['decision'] == 'installed'
    assert [4, 5, 'f'] in results['optimized-changed']['attempted']
    assert results['optimized-changed']['frames'][-1][1] == 'abcbfdeda'
    assert results['optimized-changed']['released'][0][1][4] == {
        'id': 'v10', 'uid': 'uid-4', 'version': 10}

    # No failure may leave a half-band or a release behind.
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
