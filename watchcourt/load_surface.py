"""Exercise signed Watch load measurements and the local setpoint receiver.

Two execution paths live here:

* :func:`install` is the receiver.  It accepts a *paper pattern* (a card with
  the source receipt ids and the proposed threshold for every tier), verifies
  that the card references the receipts of the samples it is applied to, and
  atomically writes (or clears) the cold ``surface`` table.
* :func:`produce` is the formal entry point.  It reads the currently accepted
  execution receipts from a native sampling ledger, computes the exact
  minimum-loss integer threshold surface, and hands the result to
  :func:`install`.  It never enumerates the Cartesian product of thresholds,
  so sparse tables with up to 96 tiers stay tractable.

:func:`audit` intentionally keeps a four-tier brute-force enumeration as an
independent check of the manual ground truth.
"""

import argparse
import json
import sqlite3
from contextlib import closing
from itertools import combinations_with_replacement, product
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import connect, replay, rows, run


MAX_TIERS = 96


# --------------------------------------------------------------------------
# Native sampling: real history -> trusted mirror -> gated execution receipts
# --------------------------------------------------------------------------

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


def current_samples(db, consumer='bench'):
    """Return the samples backed by a receipt for every visible mirror entry.

    A receipt only counts when it was really accepted and both the receipt UID
    and the sampled body agree with the UID currently visible in the trusted
    mirror.  Superseded UIDs are therefore never promoted to current readings.
    """
    entries = rows(db, "SELECT name,uid FROM mirror_entries WHERE status='visible' AND consumer=?",
                   (consumer,))
    samples = []
    for entry in entries:
        candidates = rows(db, '''
            SELECT receipt.id AS id, receipt.uid AS uid, receipt.result AS result,
                   receipt.status AS status, intent.consumer AS consumer, intent.name AS name
            FROM execution_receipts AS receipt
            JOIN reconcile_intents AS intent ON intent.id = receipt.intent
            WHERE receipt.uid=? AND intent.name=? ORDER BY receipt.rowid DESC''',
            (entry['uid'], entry['name']))
        for candidate in candidates:
            if candidate['status'] != 'accepted' or candidate['consumer'] != consumer:
                continue
            try:
                body = json.loads(candidate['result'])
            except (TypeError, ValueError):
                continue
            if body.get('name') != entry['name'] or body.get('uid') != entry['uid']:
                continue
            samples.append(dict(body, receipt=candidate['id']))
            break
    return canonical(samples)


# --------------------------------------------------------------------------
# Business rules shared by the receiver and the optimiser
# --------------------------------------------------------------------------

def canonical(samples):
    """Deterministic tier order: queue, then replicas, then name."""
    return sorted(samples, key=lambda row: (row['queue'], row['replicas'], row['name']))


def loss(samples, values):
    return sum(row['weight'] * abs(value - row['target']) for row, value in zip(samples, values))


def dominated(left, right):
    return left['queue'] <= right['queue'] and left['replicas'] <= right['replicas']


def monotone(samples, values):
    """Only tiers whose two load coordinates both do not decrease must not drop."""
    return all(not dominated(left, right) or values[i] <= values[j]
               for i, left in enumerate(samples) for j, right in enumerate(samples))


def within_replica_step(samples, values, maximum):
    """One extra replica in the same queue may raise the threshold by at most N."""
    if maximum is None:
        return True
    for i, left in enumerate(samples):
        for j, right in enumerate(samples):
            if right['queue'] == left['queue'] and right['replicas'] == left['replicas'] + 1:
                if values[j] - values[i] > maximum:
                    return False
    return True


def validate_tiers(samples, levels):
    if not samples:
        return 'no_source'
    if len(samples) > MAX_TIERS:
        return 'too_many_tiers'
    names, coordinates = set(), set()
    for row in samples:
        name = row.get('name')
        if not isinstance(name, str) or not name or name in names:
            return 'duplicate_tier'
        names.add(name)
        for field in ('queue', 'replicas', 'target', 'weight'):
            if type(row.get(field)) is not int:
                return 'bad_slots'
        coordinate = (row['queue'], row['replicas'])
        if coordinate in coordinates:
            return 'duplicate_coordinate'
        coordinates.add(coordinate)
        if not 0 <= row['target'] < levels or row['weight'] <= 0:
            return 'bad_slots'
    return None


# --------------------------------------------------------------------------
# Exact optimiser: maximum closure over a monotone integer ladder
# --------------------------------------------------------------------------

class _Flow:
    """Iterative Dinic max-flow (no recursion limit for large sparse tables)."""

    def __init__(self, size):
        self.size = size
        self.graph = [[] for _ in range(size)]

    def add(self, source, sink, capacity):
        self.graph[source].append([sink, capacity, len(self.graph[sink])])
        self.graph[sink].append([source, 0, len(self.graph[source]) - 1])

    def maxflow(self, source, sink):
        total = 0
        size, graph = self.size, self.graph
        while True:
            level = [-1] * size
            level[source] = 0
            queue = [source]
            for node in queue:
                for target, capacity, _ in graph[node]:
                    if capacity > 0 and level[target] < 0:
                        level[target] = level[node] + 1
                        queue.append(target)
            if level[sink] < 0:
                return total
            cursor = [0] * size
            while True:
                path = []
                node = source
                while node != sink:
                    advanced = False
                    while cursor[node] < len(graph[node]):
                        edge = graph[node][cursor[node]]
                        target, capacity, _ = edge
                        if capacity > 0 and level[target] == level[node] + 1:
                            path.append((node, cursor[node]))
                            node = target
                            advanced = True
                            break
                        cursor[node] += 1
                    if not advanced:
                        if node == source:
                            break
                        level[node] = -1
                        parent, _ = path.pop()
                        cursor[parent] += 1
                        node = parent
                if node != sink:
                    break
                push = min(graph[parent][index][1] for parent, index in path)
                for parent, index in path:
                    edge = graph[parent][index]
                    edge[1] -= push
                    graph[edge[0]][edge[2]][1] += push
                total += push

    def source_side(self, source):
        seen = [False] * self.size
        seen[source] = True
        stack = [source]
        while stack:
            node = stack.pop()
            for target, capacity, _ in self.graph[node]:
                if capacity > 0 and not seen[target]:
                    seen[target] = True
                    stack.append(target)
        return seen


def optimize(samples, levels, step=None, total_order=False, guard_floor=False):
    """Exact minimum-loss surface.

    Constraints: integer values in ``[0, levels)``; the two-coordinate partial
    order is non-decreasing; every real one-replica increment raises by at most
    ``step``; optionally a total order (queue, then replicas) is non-decreasing
    and/or every tier must stay at or above its target (guard floor).

    Ties are broken lexicographically on the whole table after sorting tiers by
    queue then replicas, which is encoded in the objective's low-order digits.
    """
    samples = canonical(samples)
    problem = validate_tiers(samples, levels)
    if problem:
        raise ValueError(problem)
    count = len(samples)
    base = levels

    # Low-order base-`levels` digits encode the lexicographic tie-break; the
    # high-order term makes one unit of loss outweigh every possible tie-break.
    weight = [base ** (count - 1 - rank) for rank in range(count)]
    ceiling = sum(weight[i] * (base - 1) for i in range(count))
    infinity = ceiling + 1

    nodes = {}
    for index in range(count):
        for value in range(1, base):
            nodes[index, value] = len(nodes)
    source, sink = len(nodes), len(nodes) + 1
    flow = _Flow(len(nodes) + 2)

    profit = {}
    for index, row in enumerate(samples):
        for value in range(1, base):
            margin = row['weight'] if value <= row['target'] else -row['weight']
            profit[index, value] = infinity * margin - weight[index]

    positive = negative = 0
    for (index, value), gain in profit.items():
        node = nodes[index, value]
        if gain > 0:
            flow.add(source, node, gain)
            positive += gain
        elif gain < 0:
            flow.add(node, sink, -gain)
            negative -= gain
    # Larger than any cut built from finite arcs, so an implication is never
    # the cheapest edge to sever and a forced floor is always honoured.
    barrier = positive + negative + 1

    def imply(left, right):
        flow.add(nodes[left], nodes[right], barrier)

    # A ladder is nested: picking level k implies every lower level.
    for index in range(count):
        for value in range(2, base):
            imply((index, value), (index, value - 1))

    # Partial order: a dominated tier may not exceed the tier that dominates it.
    for left in range(count):
        for right in range(count):
            if left == right:
                continue
            if dominated(samples[left], samples[right]):
                for value in range(1, base):
                    imply((left, value), (right, value))

    # Optional ordinary total order over the canonical (queue, replicas) chain.
    if total_order:
        for left, right in zip(range(count), range(1, count)):
            for value in range(1, base):
                imply((left, value), (right, value))

    # Real replica step: right tier at level k implies left tier at k - step.
    if step is not None:
        for left in range(count):
            for right in range(count):
                if (samples[right]['queue'] == samples[left]['queue'] and
                        samples[right]['replicas'] == samples[left]['replicas'] + 1):
                    for value in range(step + 1, base):
                        imply((right, value), (left, value - step))

    # Guard floor: every target level is forced into the closure.
    if guard_floor:
        for index, row in enumerate(samples):
            for value in range(1, row['target'] + 1):
                imply_forced = nodes[index, value]
                flow.add(source, imply_forced, barrier)

    flow.maxflow(source, sink)
    reachable = flow.source_side(source)
    values = [sum(1 for value in range(1, base) if reachable[nodes[index, value]])
              for index in range(count)]
    return values, loss(samples, values)


# --------------------------------------------------------------------------
# Receiver
# --------------------------------------------------------------------------

def _write_surface(path, entries):
    """Atomically replace the cold surface table, then read it back cold."""
    path = Path(path)
    if path.parent and not path.parent.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db:
        db.execute('CREATE TABLE IF NOT EXISTS surface(name TEXT PRIMARY KEY,value INTEGER,receipt TEXT)')
        db.commit()
        try:
            db.execute('BEGIN IMMEDIATE')
            db.execute('DELETE FROM surface')
            db.executemany('INSERT INTO surface VALUES(?,?,?)', entries)
            db.execute('COMMIT')
        except Exception:
            db.execute('ROLLBACK')
            raise
    with closing(sqlite3.connect(path)) as db:
        return [tuple(row) for row in db.execute('SELECT name,value,receipt FROM surface ORDER BY name')]


def install(path, samples, card, contract, levels, budget, step):
    values = card['values']
    problem = validate_tiers(samples, levels)
    slots_ok = (isinstance(values, list) and len(values) == len(samples) and
                all(type(value) is int and 0 <= value < levels for value in values))
    cost = loss(samples, values) if slots_ok and problem is None else None
    if card['source'] != [row['receipt'] for row in samples]:
        decision = 'stale_sample'
    elif problem == 'no_source':
        decision = 'no_source'
    elif problem == 'duplicate_coordinate':
        decision = 'duplicate_coordinate'
    elif problem is not None or not slots_ok:
        decision = 'bad_slots'
    elif contract not in ('guard', 'maintenance'):
        decision = 'bad_contract'
    elif not monotone(samples, values):
        decision = 'nonmonotone'
    elif not within_replica_step(samples, values, step):
        decision = 'replica_slew'
    elif contract == 'guard' and any(value < row['target'] for value, row in zip(values, samples)):
        decision = 'guard_floor'
    elif contract == 'maintenance' and budget is not None and cost > budget:
        decision = 'trim_budget'
    else:
        decision = 'surface_installed'
    entries = ([(row['name'], value, row['receipt']) for row, value in zip(samples, values)]
               if decision == 'surface_installed' else [])
    cold = _write_surface(path, entries)
    return dict(decision=decision, proposed=values if slots_ok else [], loss=cost, cold=cold)


def _reject(path, decision, values=None):
    return dict(decision=decision, proposed=values or [], loss=None, cold=_write_surface(path, []))


# --------------------------------------------------------------------------
# Formal entry point: receipts -> exact surface -> receiver
# --------------------------------------------------------------------------

def produce(native_path, output_path, contract='maintenance', *, levels, budget=None, step=None,
            consumer='bench', total_order=False):
    """Build the exact surface from current native receipts and install it.

    ``contract='guard'`` permits upward moves only and returns the least
    envelope at or above every target.  ``contract='maintenance'`` permits
    moves in both directions, minimises weight absolute deviation, and rejects
    the whole table when that minimum exceeds ``budget``.
    """
    native_path, output_path = Path(native_path), Path(output_path)
    if not native_path.exists():
        return _reject(output_path, 'no_source')
    with closing(connect(native_path)) as db:
        samples = current_samples(db, consumer)
    problem = validate_tiers(samples, levels)
    if problem:
        return _reject(output_path, problem)
    if contract not in ('guard', 'maintenance'):
        return _reject(output_path, 'bad_contract')
    try:
        values, _ = optimize(samples, levels, step=step, total_order=total_order,
                             guard_floor=(contract == 'guard'))
    except ValueError as error:
        return _reject(output_path, str(error))
    card = dict(source=[row['receipt'] for row in samples], values=values)
    return install(output_path, samples, card, contract, levels, budget, step)


def produce_from_fixture(native_path, output_path, fixture, contract='maintenance', **kwargs):
    """Populate a native ledger from a fixture, then produce and install.

    This is the documented command-line convenience: it exercises the same
    real history -> mirror -> gate path as :func:`native` and never bypasses
    the receiver.
    """
    native_path = Path(native_path)
    with closing(connect(native_path)) as db:
        native(db, fixture, False)
    options = dict(levels=fixture['levels'], step=fixture['replica_step'],
                   budget=fixture['maintenance_budget'])
    options.update(kwargs)
    return produce(native_path, output_path, contract, **options)


# --------------------------------------------------------------------------
# Four-tier audit against manual ground truth
# --------------------------------------------------------------------------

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


def _produce_main(argv):
    parser = argparse.ArgumentParser(prog='load_surface.py produce')
    parser.add_argument('--native', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--contract', choices=['guard', 'maintenance'], default='maintenance')
    parser.add_argument('--fixture', type=Path,
                        help='seed an empty native ledger from this fixture first')
    parser.add_argument('--levels', type=int)
    parser.add_argument('--budget', type=int)
    parser.add_argument('--step', type=int)
    parser.add_argument('--consumer', default='bench')
    parser.add_argument('--total-order', action='store_true')
    args = parser.parse_args(argv)
    options = dict(consumer=args.consumer, total_order=args.total_order)
    if args.budget is not None:
        options['budget'] = args.budget
    if args.step is not None:
        options['step'] = args.step
    if args.fixture is not None:
        fixture = json.loads(args.fixture.read_text())
        options.setdefault('budget', fixture.get('maintenance_budget'))
        if args.levels is None:
            options['levels'] = fixture['levels']
        if args.step is None:
            options['step'] = fixture['replica_step']
        result = produce_from_fixture(args.native, args.output, fixture, args.contract, **options)
    else:
        if args.levels is None:
            parser.error('--levels is required without --fixture')
        options['levels'] = args.levels
        result = produce(args.native, args.output, args.contract, **options)
    print(json.dumps(result, sort_keys=True))
    if result['decision'] != 'surface_installed':
        raise SystemExit(2)


def main(argv=None):
    import sys
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] == 'produce':
        return _produce_main(argv[1:])
    parser = argparse.ArgumentParser()
    parser.add_argument('fixture', type=Path)
    args = parser.parse_args(argv)
    with TemporaryDirectory() as directory:
        print(json.dumps(audit(json.loads(args.fixture.read_text()), Path(directory)), sort_keys=True))


if __name__ == '__main__':
    main()
