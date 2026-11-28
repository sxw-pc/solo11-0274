"""Automatic offline correction of a signed step line after a withdrawal.

A maintenance pulse is signed, then withdrawn by a later signature; the prime and
reserve steps after it stay in force.  A human can hand over an order that records
only *what was withdrawn* and *what reserve floor must survive* -- never the
prefilled amounts on the paper tickets.  From that order this module re-reads the
real source bodies, the true device UID's base board and every step's signed
range and observed amount, replays the retained steps in their original order and
settles the whole retained suffix as one problem.

An amount may move only inside the integer interval signed to its step; fixed
amounts never move.  Every post-step slot must stay in ``0..cap`` with the total
conserved, withdrawn steps never come back, no signed remaining step may be
skipped, and the final board must meet the signed reserve floor.  Among complete
routes the earliest step is fixed first by distance to its observed amount and
then by the smaller amount.

If a route exists it is written as source version ``head + 1`` and forwarded
through Watch into the panel readout mirror inside the same transaction that
records the correction receipt; the mirror must already show the very UID and
version this run recomputed against.  A missing route, a foreign/re-attached UID
or a refused increment leaves the head and the mirror cursor exactly where they
were, with no partial correction.

Everything here is local and synthetic: no cluster, network or device is touched.
"""
import json

from .store import one, run

SLOTS = ('a', 'b', 'c', 'd')
MAX_CAP = 32
MAX_STEPS = 16
READOUT = 'panel-readout'
RESOURCE = 'panels'

SCHEMA = '''
CREATE TABLE IF NOT EXISTS step_corrections(id TEXT PRIMARY KEY, name TEXT, uid TEXT,
    consumer TEXT, session TEXT, head_id TEXT, head_version INTEGER, version INTEGER,
    amounts TEXT, levels TEXT);
'''


class CorrectionError(Exception):
    """The order cannot be fulfilled; no partial correction may be written."""


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _check_levels(raw, where, cap):
    if not isinstance(raw, dict) or set(raw) != set(SLOTS):
        raise ValueError(f'{where}: expected exactly slots {list(SLOTS)}')
    if any(not _is_int(raw[slot]) for slot in SLOTS):
        raise ValueError(f'{where}: slots must be integers')
    if any(not 0 <= raw[slot] <= cap for slot in SLOTS):
        raise ValueError(f'{where}: slot outside 0..{cap}')
    return {slot: raw[slot] for slot in SLOTS}


def _move(state, step, amount, cap):
    """Apply one step, or None when the source lacks stock or the target overflows."""
    source, target = step['from'], step['to']
    if state[source] < amount or state[target] + amount > cap:
        return None
    moved = dict(state)
    moved[source] = state[source] - amount
    moved[target] = state[target] + amount
    return moved


def plan_correction(initial, steps, cap, floor):
    """Best complete route over the retained suffix, or raise ``CorrectionError``.

    Sound and complete: the earliest step is chosen first, and an amount is only
    branched into if its *entire* remaining suffix can still reach the floor.  The
    candidate order is ``(distance to observed, amount)`` so a closer amount wins
    and the smaller amount wins a distance tie.
    """
    if not isinstance(steps, list) or not steps or len(steps) > MAX_STEPS:
        raise ValueError(f'retained steps must be 1..{MAX_STEPS} in order')
    if not _is_int(cap) or not 0 <= cap <= MAX_CAP:
        raise ValueError(f'cap must be an integer in 0..{MAX_CAP}')
    initial = _check_levels(initial, 'initial', cap)
    floor = {slot: floor.get(slot, 0) for slot in SLOTS}
    if any(not _is_int(value) or not 0 <= value <= cap for value in floor.values()):
        raise ValueError('floor is outside the slot capacity')

    memo = {}

    def feasible(index, state):
        key = (index, tuple(state[slot] for slot in SLOTS))
        if key in memo:
            return memo[key]
        if index == len(steps):
            answer = all(state[slot] >= floor[slot] for slot in SLOTS)
        else:
            step = steps[index]
            answer = any(feasible(index + 1, moved) for moved in
                         (_move(state, step, amount, cap)
                          for amount in range(step['lo'], step['hi'] + 1))
                         if moved is not None)
        memo[key] = answer
        return answer

    def search(index, state):
        if index == len(steps):
            return []
        step = steps[index]
        candidates = sorted(
            (amount for amount in range(step['lo'], step['hi'] + 1)
             if _move(state, step, amount, cap) is not None),
            key=lambda amount: (abs(amount - step['observed']), amount))
        for amount in candidates:
            moved = _move(state, step, amount, cap)
            if not feasible(index + 1, moved):
                continue
            tail = search(index + 1, moved)
            if tail is not None:
                return [amount] + tail
        return None

    amounts = search(0, initial)
    if amounts is None:
        raise CorrectionError('no_complete_route')

    state, reached = dict(initial), []
    for step, amount in zip(steps, amounts):
        state = _move(state, step, amount, cap)
        if state is None or not all(0 <= state[slot] <= cap for slot in SLOTS):
            raise CorrectionError('no_complete_route')
        reached.append({'id': step['id'], 'amount': amount, 'level': dict(state)})
    if not all(state[slot] >= floor[slot] for slot in SLOTS):
        raise CorrectionError('no_complete_route')
    return {'amounts': {step['id']: amount for step, amount in zip(steps, amounts)},
            'reached': reached, 'final': state}


def _read_step(step, cap, seen):
    if not isinstance(step, dict) or not isinstance(step.get('id'), str) \
            or not step['id'] or step['id'] in seen \
            or step.get('from') not in SLOTS or step.get('to') not in SLOTS \
            or step['from'] == step['to'] \
            or any(not _is_int(step.get(field)) for field in ('lo', 'hi', 'observed')) \
            or not 0 <= step['lo'] <= step['hi'] <= cap:
        raise CorrectionError('source_step_unreadable')
    return {'id': step['id'], 'from': step['from'], 'to': step['to'], 'lo': step['lo'],
            'hi': step['hi'], 'observed': step['observed']}


def read_source(db, name, uid, cap, *, consumer=READOUT, session=None):
    """Read the real source line, its UID head and the mirror cursor from SQLite."""
    latest = one(db, 'SELECT * FROM resource_versions WHERE name=? '
                      'ORDER BY version DESC LIMIT 1', (name,))
    if not latest:
        raise CorrectionError('source_missing')
    session_id = session or 'panel-session'
    current = one(db, 'SELECT * FROM sync_sessions WHERE id=?', (session_id,))
    displayed = one(db, 'SELECT * FROM mirror_entries WHERE consumer=? AND name=?',
                    (consumer, name))
    if (not current or current['consumer'] != consumer or not displayed
            or latest['uid'] != uid or displayed['uid'] != uid
            or current['status'] != 'trusted'
            or displayed['status'] != 'visible'
            or displayed['version'] != latest['version']
            or current['cursor'] != latest['version']):
        raise CorrectionError('wrong_panel')

    mark = one(db, 'SELECT MAX(through) v FROM compact_marks WHERE resource=?',
               (current['resource'],))
    if mark['v'] is not None and latest['version'] + 1 <= mark['v']:
        raise CorrectionError('history_gone')

    initial, steps, seen = None, [], set()
    for row in db.execute("SELECT * FROM resource_versions WHERE name=? AND uid=? "
                          "AND action!='delete' ORDER BY version", (name, uid)):
        body = json.loads(row['body'] or '{}')
        if body.get('correction_of') is not None:
            raise CorrectionError('line_already_corrected')
        if initial is None:
            initial = _check_levels(body.get('level'), f'base {row["id"]}', cap)
            continue
        if len(steps) >= MAX_STEPS:
            raise CorrectionError('source_step_unreadable')
        step = _read_step(body.get('step'), cap, seen)
        seen.add(step['id'])
        steps.append(step)
    if initial is None or not steps:
        raise CorrectionError('source_missing')
    return {'latest': latest, 'session': current, 'initial': initial, 'steps': steps}


def _read_order(order, cap, labels):
    """Read only the withdrawal and the reserve floor; prefilled amounts are ignored."""
    withdrawn = order.get('withdraw')
    if not isinstance(withdrawn, list) or not all(isinstance(x, str) for x in withdrawn):
        raise ValueError('withdraw must be a list of step ids')
    if len(set(withdrawn)) != len(withdrawn):
        raise ValueError('withdraw repeats a step id')
    if not set(withdrawn) <= labels:
        raise ValueError('unrecognized_step')
    floor = order.get('floor', {})
    if not isinstance(floor, dict) or not set(floor) <= set(SLOTS):
        raise ValueError(f'floor must name slots from {list(SLOTS)}')
    floor = {slot: floor.get(slot, 0) for slot in SLOTS}
    if any(not _is_int(value) or not 0 <= value <= cap for value in floor.values()):
        raise ValueError('floor is outside the slot capacity')
    return set(withdrawn), floor


def _publish(db, name, uid, order, plan, source, producer):
    """Source write, Watch delivery and mirror advance under one savepoint."""
    from . import history, mirror

    consumer = order.get('consumer', READOUT)
    version = source['latest']['version'] + 1
    source_id = f'{producer}-source-{version}'
    body = {'correction_of': source['latest']['id'], 'amounts': plan['amounts'],
            'level': plan['final']}

    def undo():
        db.execute('ROLLBACK TO correction')
        db.execute('RELEASE correction')

    db.execute('SAVEPOINT correction')
    written = history.handle(db, {
        'op': 'write', 'id': source_id, 'name': name, 'uid': uid, 'version': version,
        'action': 'put', 'body': json.dumps(body, sort_keys=True)})
    if written['decision'] != 'version_written':
        undo()
        return written
    delivered = history.handle(db, {
        'op': 'deliver', 'id': f'{producer}-deliver-{version}', 'consumer': consumer,
        'resource': source['session']['resource'], 'resource_version': source_id,
        'version': version})
    if delivered['decision'] != 'event_delivered':
        undo()
        return delivered
    applied = mirror.handle(db, {
        'op': 'apply', 'id': f'{producer}-apply-{version}',
        'session': source['session']['id'], 'resource_version': source_id})
    if applied['decision'] != 'mirror_advanced':
        undo()
        return applied

    db.execute('INSERT INTO step_corrections VALUES(?,?,?,?,?,?,?,?,?,?)',
               (producer, name, uid, consumer, source['session']['id'],
                source['latest']['id'], source['latest']['version'], version,
                json.dumps(plan['amounts'], sort_keys=True),
                json.dumps(plan['final'], sort_keys=True)))
    db.execute('RELEASE correction')

    actual = json.loads(one(db, 'SELECT body FROM resource_versions WHERE id=?',
                            (source_id,))['body'])
    return {'decision': 'correction_written',
            'original': {'id': source['latest']['id'],
                         'version': source['latest']['version'],
                         'uid': source['latest']['uid']},
            'amounts': plan['amounts'], 'reached': plan['reached'],
            'levels': actual['level'], 'version': version, 'source': source_id,
            'mirror': one(db, 'SELECT uid,version,status FROM mirror_entries '
                              'WHERE consumer=? AND name=?', (consumer, name))}


def _validate_declared(steps, cap, source_steps):
    """Structural bounds on the order's declared line; it must agree with the source."""
    if steps is None:
        return
    if not isinstance(steps, list) or len(steps) > MAX_STEPS:
        raise ValueError(f'at most {MAX_STEPS} ordered steps are supported')
    seen = set()
    for step in steps:
        _read_step(step, cap, seen)
        seen.add(step['id'])
    if [step['id'] for step in steps] != [step['id'] for step in source_steps]:
        raise ValueError('declared_steps_disagree_with_source')


def handle(db, x):
    """One correction order, re-read from the ledger and published atomically."""
    try:
        name, uid, cap = x.get('name'), x.get('uid'), x.get('cap')
        if not isinstance(name, str) or not name or not isinstance(uid, str) or not uid:
            raise ValueError('order needs a panel name and uid')
        if not _is_int(cap) or not 0 <= cap <= MAX_CAP:
            raise ValueError(f'cap must be an integer in 0..{MAX_CAP}')
        source = read_source(db, name, uid, cap, consumer=x.get('consumer', READOUT),
                             session=x.get('session'))
        _validate_declared(x.get('steps'), cap, source['steps'])
        withdrawn, floor = _read_order(x, cap, {step['id'] for step in source['steps']})
        retained = [step for step in source['steps'] if step['id'] not in withdrawn]
        if not retained:
            raise ValueError('order withdraws every signed step')
        plan = plan_correction(source['initial'], retained, cap, floor)
        return _publish(db, name, uid, x, plan, source, x['event_id'])
    except CorrectionError as error:
        return _rejected(db, x, str(error))
    except ValueError as error:
        return _rejected(db, x, str(error))


def _rejected(db, x, decision):
    """Refuse with the untouched head so the caller can audit the refusal."""
    latest = None
    if isinstance(x.get('name'), str):
        latest = one(db, 'SELECT id,uid,version FROM resource_versions WHERE name=? '
                         'ORDER BY version DESC LIMIT 1', (x['name'],))
    return {'decision': decision, 'version': latest['version'] if latest else 0,
            'original': latest}


# --- offline entry: build a real local ledger, run an order, replay it ----------

def plant(db, panel, *, mutate=None, reattached=False):
    """Write a fixture's signed step line and readout mirror into the real ledger."""
    from .step_probe import act, forward, movement, write_source

    mutate = mutate or {}
    state = panel['initial'].copy()
    source = write_source(db, panel, 1, {'level': state})
    forward(db, 1, source, apply=False)
    act(db, 'mirror', 'start', 'sync_started', op='start', id='panel-session',
        consumer=READOUT, resource=RESOURCE, snapshot='panel-list', version=1)
    act(db, 'mirror', 'page', 'page_accepted', op='page', id='page',
        session='panel-session', snapshot='panel-list', page=1, last_page=1,
        items=[{'name': panel['name'], 'uid': panel['uid']}])
    act(db, 'mirror', 'finish', 'snapshot_trusted', op='finish', session='panel-session')
    for version, original in enumerate(panel['steps'], 2):
        step = {**original, **mutate.get(original['id'], {})}
        state = movement(state, step, step['observed'], panel['cap'])
        source = write_source(db, panel, version, {'step': step, 'level': state})
        forward(db, version, source)
    if reattached:
        version += 1
        forward(db, version, write_source(db, panel, version, {}, action='delete'))
        version += 1
        forward(db, version, write_source(db, panel, version, {'level': state},
                                          uid='panel-two'))
    return db


def _order_input(panel, order, *, event_id, consumer=READOUT, session='panel-session'):
    values = {'event_id': event_id, 'name': panel['name'], 'uid': panel['uid'],
              'cap': panel['cap'], 'withdraw': order['withdraw'],
              'floor': order.get('floor', {}), 'consumer': consumer, 'session': session}
    if 'steps' in order:
        values['steps'] = order['steps']
    return values


def run_order(db, panel, order, *, event_id='correct'):
    """Submit one correction order through the registered offline command."""
    return run(db, 'correction', _order_input(panel, order, event_id=event_id))


def _board(fixture):
    """The four-slot board and signed step line a regression seat replays on."""
    board = fixture.get('board', fixture)
    return {'name': board['name'], 'uid': board['uid'], 'cap': board['cap'],
            'initial': board['initial'], 'steps': board['steps']}


def _position(db, name):
    """Where the true head and the readout cursor sit right now."""
    head = one(db, 'SELECT id,uid,version FROM resource_versions WHERE name=? '
                    'ORDER BY version DESC LIMIT 1', (name,))
    entry = one(db, 'SELECT uid,version,status FROM mirror_entries WHERE consumer=? AND name=?',
                (READOUT, name))
    cursor = one(db, 'SELECT cursor FROM sync_sessions WHERE consumer=? AND resource=? '
                     'ORDER BY rowid DESC LIMIT 1', (READOUT, RESOURCE))
    return {'head': head, 'mirror': entry, 'cursor': cursor['cursor'] if cursor else None}


def evaluate(fixture, seat, *, event_id='correct'):
    """Plant a seat's ledger, submit its order, then report outcome, positions, replay."""
    from tempfile import TemporaryDirectory
    from pathlib import Path
    from .store import connect, replay

    with TemporaryDirectory() as temp:
        path = Path(temp) / 'seat.sqlite'
        db = connect(str(path))
        try:
            board = _board(fixture)
            plant(db, board, mutate=seat.get('mutate'),
                  reattached=seat.get('reattached', False))
            order = {'withdraw': seat['withdraw'], 'floor': seat['floor']}
            if 'steps' in seat:
                order['steps'] = seat['steps']
            before = _position(db, board['name'])
            result = run_order(db, board, order, event_id=event_id)
            if seat.get('retry'):
                result['retried'] = run_order(db, board, order, event_id=event_id)
            after = _position(db, board['name'])
        finally:
            db.close()
        result['replay'] = replay(path)
        result['before'], result['after'] = before, after
    return result


def regression(fixture):
    """Run every declared seat through the automatic entrance and report all of them."""
    boards = fixture.get('boards')
    results = {'seats': {}}
    for label, seat in fixture['seats'].items():
        board = fixture.get('board') if boards is None else boards[seat.get('board')]
        seat_fixture = dict(fixture, board=board)
        results['seats'][label] = evaluate(seat_fixture, seat, event_id=f'correct-{label}')
    return results


def main(argv=None):
    import argparse
    from pathlib import Path
    parser = argparse.ArgumentParser(prog='watchcourt.step_correction',
                                     description=__doc__)
    parser.add_argument('fixture', type=Path)
    args = parser.parse_args(argv)
    fixture = json.loads(args.fixture.read_text(encoding='utf-8'))
    print(json.dumps(regression(fixture), ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
