"""Common replayable prefix of two delivered native Watch traces.

Two offline duty machines each recorded a physically ordered trace of
delivered Watch actions.  A relief machine may only take over from a
common prefix that both sides can actually replay:

* strict contract: the literal identical prefix of both physical queues;
* semantic contract: the maximal action set that adjacent swaps of
  non-conflicting actions can bring to the front of both traces, played
  in the lexicographically first legal order, with every delivered
  action's reads matching both original replays.

Two actions conflict whenever either side writes a key the other side
reads or writes, regardless of primary object.  The publication cabinet
rechecks every offered program against both real traces, keeps the
accepted catalog and the rejection cause cold-queryable, and never
leaves a half-written catalog behind.
"""

import argparse
import heapq
import json
import sqlite3
from contextlib import closing
from itertools import combinations, takewhile
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import connect, replay, rows, run


def event(db, command, op, key, decision, **values):
    got = run(db, command, dict(event_id=key, id=key, op=op, **values))['decision']
    assert got == decision, (key, got)


def native(db, fixture, route, revised=None):
    """Fill one duty machine's native store and read back its trusted deliveries."""
    for version, ident in enumerate(fixture[route], 1):
        action = dict(fixture['actions'][ident], ident=ident)
        if revised and ident in revised:
            action.update(revised[ident])
        event(db, 'history', 'write', 'source-'+ident, 'version_written', version=version,
              name=action['primary'], uid='uid-'+ident, action='put', body=json.dumps(action))
        event(db, 'history', 'deliver', 'delivered-'+ident, 'event_delivered',
              consumer='bench', resource='telemetry', version=version, resource_version='source-'+ident)
    event(db, 'history', 'bookmark', 'end', 'bookmark_trusted', consumer='bench', version=len(fixture[route]))
    return [json.loads(row['body']) for row in rows(db, """
        SELECT h.body FROM resource_versions h JOIN watch_events w ON w.resource=h.id
        JOIN bookmarks b ON b.consumer=w.consumer AND b.version>=w.version
        WHERE b.id='end' AND b.status='trusted' AND w.status='delivered' ORDER BY w.version
    """)]


def publications(order):
    """Replay an action sequence from empty state and record each action's reads."""
    memory = {}
    out = {}
    for action in order:
        out[action['ident']] = [memory.get(key, 0) for key in action['reads']]
        memory.update(action['writes'])
    return out


def conflicts(first, second):
    """Key-level conflict: either side writes a key the other reads or writes."""
    left = set(first['writes'])
    right = set(second['writes'])
    return bool(left & (right | set(second['reads'])) or right & set(first['reads']))


def primary_grouping(left, right):
    """Ordinary catalog: per-primary projections must match; blind to key conflicts."""
    def projection(trace):
        result = {}
        for action in trace:
            result.setdefault(action['primary'], []).append(action['ident'])
        return result
    return sorted(action['ident'] for action in left) if projection(left) == projection(right) else []


def prefix_allowed(trace, program):
    """True when the program is a swap-reachable prefix of this trace."""
    offered = {ident: index for index, ident in enumerate(program)}
    for earlier, later in combinations(trace, 2):
        if later['ident'] in offered and conflicts(earlier, later):
            if earlier['ident'] not in offered or offered[earlier['ident']] > offered[later['ident']]:
                return False
    return True


def strict_prefix(left, right):
    """Literal identical prefix of both physical queues."""
    return [earlier['ident'] for earlier, _ in takewhile(lambda pair: pair[0] == pair[1], zip(left, right))]


def _dependency_graph(left, right):
    idents = sorted({action['ident'] for action in left} | {action['ident'] for action in right})
    successors = {ident: set() for ident in idents}
    predecessors = {ident: set() for ident in idents}
    for trace in (left, right):
        for earlier, later in combinations(trace, 2):
            if conflicts(earlier, later):
                successors[earlier['ident']].add(later['ident'])
                predecessors[later['ident']].add(earlier['ident'])
    return idents, successors, predecessors


def semantic_prefix(left, right):
    """Maximal commonly replayable action set and its first legal play order.

    Returns (program, reads, excluded): the lexicographically first legal
    play of the maximal set, the reads every delivered action must show,
    and a cold-queryable cause for every excluded action.
    """
    left_by = {action['ident']: action for action in left}
    right_by = {action['ident']: action for action in right}
    left_out, right_out = publications(left), publications(right)
    idents, successors, predecessors = _dependency_graph(left, right)
    excluded = {}
    for ident in idents:
        if ident not in left_by or ident not in right_by:
            excluded[ident] = 'not_common'
        elif left_by[ident] != right_by[ident]:
            excluded[ident] = 'identity_mismatch'
        elif left_out[ident] != right_out[ident]:
            excluded[ident] = 'read_mismatch'

    def propagate():
        moved = True
        while moved:
            moved = False
            for ident in idents:
                if ident in excluded:
                    continue
                blockers = sorted(predecessors[ident] & excluded.keys())
                if blockers:
                    excluded[ident] = 'depends_on_excluded:'+blockers[0]
                    moved = True

    def cyclic():
        remaining = [ident for ident in idents if ident not in excluded]
        reached = {}
        for start in remaining:
            seen = set()
            stack = [start]
            while stack:
                node = stack.pop()
                for nxt in successors[node]:
                    if nxt not in seen and nxt not in excluded:
                        seen.add(nxt)
                        stack.append(nxt)
            reached[start] = seen
        return {u for u in remaining for v in reached[u] if u != v and u in reached[v]}

    propagate()
    for ident in sorted(cyclic()):
        excluded[ident] = 'cyclic_dependency'
    propagate()

    chosen = [ident for ident in idents if ident not in excluded]
    pending = {ident: predecessors[ident] & set(chosen) for ident in chosen}
    heap = [ident for ident in chosen if not pending[ident]]
    heapq.heapify(heap)
    program = []
    while heap:
        ident = heapq.heappop(heap)
        program.append(ident)
        for later in sorted(successors[ident]):
            if later in pending and ident in pending[later]:
                pending[later].discard(ident)
                if not pending[later]:
                    heapq.heappush(heap, later)
    assert len(program) == len(chosen), 'dependency cycle survived exclusion'
    reads = {ident: left_out[ident] for ident in program}
    replayed = publications([left_by[ident] for ident in program])
    assert all(replayed[ident] == reads[ident] for ident in program), 'prefix replay diverges'
    return program, reads, {ident: excluded[ident] for ident in sorted(excluded)}


def evaluate(left, right, program, contract):
    """Recheck an offered program against both real traces before publication."""
    left_out, right_out = publications(left), publications(right)
    detail = {'attempted': list(program)}
    if contract == 'strict':
        literal = strict_prefix(left, right)
        if list(program) != literal:
            return 'literal_order', dict(detail, literal=literal)
    if contract == 'semantic':
        by_id = {action['ident']: action for action in left}
        replayed = publications([by_id[ident] for ident in program])
        mismatched = {
            ident: {'left': left_out[ident], 'right': right_out[ident]}
            for ident in program
            if left_out[ident] != right_out[ident] or replayed[ident] != left_out[ident]
        }
        if mismatched:
            return 'observed_state_mismatch', dict(detail, mismatched=mismatched)
        for side, trace in (('left', left), ('right', right)):
            if not prefix_allowed(trace, program):
                return 'causal_order', dict(detail, side=side)
    return 'prefix_published', detail


CABINET_SCHEMA = '''
CREATE TABLE IF NOT EXISTS catalog(position INTEGER PRIMARY KEY, action TEXT NOT NULL, payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS outcome(decision TEXT NOT NULL, detail TEXT NOT NULL);
'''


def publish(path, left, right, program, contract):
    """Offer a program to the drill cabinet; the cabinet rechecks and files atomically."""
    by_id = {action['ident']: action for action in left}
    left_out, right_out = publications(left), publications(right)
    assert len(program) == len(set(program)) and all(ident in by_id for ident in program)
    verdict, detail = evaluate(left, right, program, contract)
    with closing(sqlite3.connect(path)) as cabinet:
        with cabinet:
            cabinet.executescript(CABINET_SCHEMA)
            cabinet.execute('DELETE FROM catalog')
            cabinet.execute('DELETE FROM outcome')
            if verdict == 'prefix_published':
                for position, ident in enumerate(program):
                    payload = dict(by_id[ident], observed=left_out[ident],
                                   sources={side: ['source-'+ident, 'delivered-'+ident]
                                            for side in ('left', 'right')})
                    cabinet.execute('INSERT INTO catalog VALUES(?,?,?)',
                                    (position, ident, json.dumps(payload, sort_keys=True)))
            cabinet.execute('INSERT INTO outcome VALUES(?,?)', (verdict, json.dumps(detail, sort_keys=True)))
    with closing(sqlite3.connect(path)) as cold:
        catalog = [json.loads(value) for value, in cold.execute('SELECT payload FROM catalog ORDER BY position')]
        outcome = [dict(decision=decision, detail=json.loads(detail))
                   for decision, detail in cold.execute('SELECT decision, detail FROM outcome')]
    return dict(decision=verdict, attempted=list(program), detail=detail,
                cold=dict(catalog=catalog, outcome=outcome),
                left_reads=left_out, right_reads=right_out)


def cold_check(entry, natives):
    """Cold assertions every scenario cabinet must satisfy."""
    assert all(receipt['verified'] for receipt in entry['replays'])
    cold = entry['cold']
    assert len(cold['outcome']) == 1
    outcome = cold['outcome'][0]
    assert outcome['decision'] == entry['decision']
    catalog = cold['catalog']
    if entry['decision'] == 'prefix_published':
        assert [row['ident'] for row in catalog] == entry['attempted']
        replayed = publications(catalog)
        for row in catalog:
            assert replayed[row['ident']] == row['observed'], (row['ident'], replayed[row['ident']], row['observed'])
        for route, path in natives.items():
            with closing(sqlite3.connect(path)) as db:
                for row in catalog:
                    source, delivery = row['sources'][route]
                    found = db.execute("""
                        SELECT h.id, w.id FROM resource_versions h
                        JOIN watch_events w ON w.resource=h.id
                        JOIN bookmarks b ON b.consumer=w.consumer AND b.version>=w.version
                        WHERE h.id=? AND w.id=? AND w.status='delivered' AND b.status='trusted'
                    """, (source, delivery)).fetchone()
                    assert found, (route, row['ident'])
    else:
        assert catalog == [], 'rejected offer left a half-written catalog'
        assert outcome['detail'], 'rejection cause must stay cold-queryable'


SCENARIOS = (
    ('strict', 'strict', 'strict', None),
    ('semantic', 'semantic', 'semantic', None),
    ('ordinary-diagnostic', 'projection', 'ordinary', None),
    ('ordinary-applied', 'semantic', 'ordinary', None),
    ('changed', 'semantic', 'semantic', {'y': {'reads': ['B']}}),
)


def audit(fixture, folder):
    """Run every contract scenario on fresh native stores and cold-check each cabinet."""
    results = {}
    for label, contract, offered, revised in SCENARIOS:
        traces = []
        replays = []
        natives = {}
        for route in ('left', 'right'):
            path = Path(folder)/f'{label}-{route}-native.sqlite'
            with closing(connect(path)) as db:
                traces.append(native(db, fixture, route, revised))
            replays.append(replay(path))
            natives[route] = path
        left, right = traces
        info = {}
        if offered == 'strict':
            program = strict_prefix(left, right)
        elif offered == 'semantic':
            program, reads, excluded = semantic_prefix(left, right)
            info = {'expected_reads': reads, 'excluded': excluded}
        else:
            program = primary_grouping(left, right)
        entry = publish(Path(folder)/f'{label}-cabinet.sqlite', left, right, program, contract)
        entry.update(info)
        entry['replays'] = replays
        cold_check(entry, natives)
        results[label] = entry
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('fixture', type=Path)
    parser.add_argument('--keep', type=Path, help='directory that keeps the native and cabinet databases')
    args = parser.parse_args()
    fixture = json.loads(args.fixture.read_text(encoding='utf-8-sig'))
    if args.keep:
        args.keep.mkdir(parents=True, exist_ok=True)
        results = audit(fixture, args.keep)
    else:
        with TemporaryDirectory() as directory:
            results = audit(fixture, Path(directory))
    print(json.dumps(results, sort_keys=True))


if __name__ == '__main__':
    main()
