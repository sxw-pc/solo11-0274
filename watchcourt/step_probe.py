"""Execute prefilled correction tickets against a real local source and mirror."""
import argparse
import json
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import connect, one, replay, run


def act(db, command, event_id, expected, **values):
    result = run(db, command, dict(event_id=event_id, **values))
    if result['decision'] != expected:
        raise ValueError((event_id, result))
    return result


def movement(state, step, amount, cap):
    if not step['lo'] <= amount <= step['hi']:
        raise ValueError('unsigned_amount')
    source, target = step['from'], step['to']
    if state[source] < amount or state[target] + amount > cap:
        raise ValueError('wrong_reserve')
    return {**state, source: state[source] - amount, target: state[target] + amount}


def write_source(db, fixture, version, body, action='put', uid=None):
    key = f'source-{version}'
    act(db, 'history', key, 'version_written', op='write', id=key, name=fixture['name'],
        uid=uid or fixture['uid'], version=version, action=action,
        body=json.dumps(body, sort_keys=True))
    return key


def forward(db, version, source, *, apply=True):
    key = f'deliver-{version}'
    act(db, 'history', key, 'event_delivered', op='deliver', id=key, consumer='panel-readout',
        resource='panels', resource_version=source, version=version)
    if apply:
        act(db, 'mirror', f'apply-{version}', 'mirror_advanced', op='apply',
            session='panel-session', resource_version=source)


def plant(db, fixture, moved=False, reattached=False):
    state = fixture['initial'].copy()
    source = write_source(db, fixture, 1, {'level': state})
    forward(db, 1, source, apply=False)
    act(db, 'mirror', 'start', 'sync_started', op='start', id='panel-session',
        consumer='panel-readout', resource='panels', snapshot='panel-list', version=1)
    act(db, 'mirror', 'page', 'page_accepted', op='page', id='page', session='panel-session',
        snapshot='panel-list', page=1, last_page=1,
        items=[{'name': fixture['name'], 'uid': fixture['uid']}])
    act(db, 'mirror', 'finish', 'snapshot_trusted', op='finish', session='panel-session')
    for version, original in enumerate(fixture['steps'], 2):
        step = original.copy()
        if moved and step['id'] == 'reserve':
            step.update(lo=4, hi=4, observed=4)
        state = movement(state, step, step['observed'], fixture['cap'])
        source = write_source(db, fixture, version, {'step': step, 'level': state})
        forward(db, version, source)
    if reattached:
        version += 1
        forward(db, version, write_source(db, fixture, version, {}, action='delete'))
        version += 1
        forward(db, version, write_source(db, fixture, version, {'level': state}, uid='panel-two'))


def head(db, fixture):
    return one(db, 'SELECT * FROM resource_versions WHERE name=? ORDER BY version DESC LIMIT 1',
               (fixture['name'],))


def reconstruct_ticket(db, fixture, ticket):
    latest = head(db, fixture)
    displayed = one(db, 'SELECT * FROM mirror_entries WHERE consumer=? AND name=?',
                    ('panel-readout', fixture['name']))
    if (latest['uid'] != fixture['uid'] or displayed['uid'] != latest['uid']
            or displayed['version'] != latest['version'] or displayed['status'] != 'visible'):
        raise ValueError('wrong_panel')
    levels = None
    used = set()
    reached = []
    for row in db.execute('SELECT body FROM resource_versions WHERE name=? AND uid=? ORDER BY version',
                          (fixture['name'], fixture['uid'])):
        record = json.loads(row['body'])
        if levels is None:
            levels = record['level']
            continue
        step = record['step']
        label = step['id']
        if label in ticket['withdraw']:
            continue
        levels = movement(levels, step, ticket['amounts'][label], fixture['cap'])
        used.add(label)
        reached.append([label, levels])
    if used != set(ticket['amounts']):
        raise ValueError('unrecognized_step')
    if any(levels[key] < value for key, value in ticket['floor'].items()):
        raise ValueError('floor_unmet')
    return latest, levels, reached


def execute_ticket(db, fixture, ticket):
    """Mechanical simulation of an already signed ticket, with no choice of amounts."""
    original = head(db, fixture)
    try:
        latest, levels, reached = reconstruct_ticket(db, fixture, ticket)
    except ValueError as error:
        return {'decision': str(error), 'version': original['version']}
    version = latest['version'] + 1
    source = write_source(db, fixture, version, {'correction_of': latest['id'], 'level': levels})
    forward(db, version, source)
    return {'decision': 'correction_written', 'levels': json.loads(head(db, fixture)['body'])['level'],
            'version': version, 'reached': reached,
            'mirror': one(db, 'SELECT uid,version,status FROM mirror_entries WHERE consumer=? AND name=?',
                          ('panel-readout', fixture['name']))}


def observe(fixture, directory):
    cases = [(key, ticket, False, False) for key, ticket in fixture['paper_tickets'].items()]
    closer = {**fixture['paper_tickets']['plant'], 'amounts': {'prime': 3, 'reserve': 4}}
    cases.extend([('reserve-larger', closer, True, False),
                  ('replaced', fixture['paper_tickets']['plant'], False, True)])
    findings = {}
    for label, ticket, moved, reattached in cases:
        path = directory / f'{label}.sqlite'
        with closing(connect(path)) as db:
            plant(db, fixture, moved, reattached)
            findings[label] = execute_ticket(db, fixture, ticket)
        findings[label]['replay'] = replay(path)
    return findings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('fixture', type=Path)
    args = parser.parse_args()
    fixture = json.loads(args.fixture.read_text(encoding='utf-8'))
    with TemporaryDirectory() as temp:
        print(json.dumps(observe(fixture, Path(temp)), ensure_ascii=False, sort_keys=True))


if __name__ == '__main__':
    main()
