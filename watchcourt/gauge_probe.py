"""Drive already filled test tapes through the live SQLite gauge-reader surrogate."""
import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import connect, replay, rows, run


def act(db, command, expected, key, **fields):
    got = run(db, command, dict(event_id=key, id=key, **fields))
    assert got['decision'] == expected, (key, got)


def plant(db, fixture, moved):
    items = [('lane-'+str(i), slip) for i,slip in enumerate(fixture['slips'])]
    items.append(('settings', {k:fixture[k] for k in ('first','repair_last','size','ceiling','step_limit')}))
    for version,(name,body) in enumerate(items,1):
        if moved and name=='lane-4':
            body = [*body[:3], body[3]+1]
        act(db,'history','version_written',f'source-{version}',op='write',name=name,
            uid=f'{name}-uid',version=version,action='put',body=json.dumps(body))
        act(db,'history','event_delivered',f'event-{version}',op='deliver',version=version,
            resource_version=f'source-{version}',consumer='reader',resource='slips')
        if version==1:
            act(db,'mirror','sync_started','session',op='start',consumer='reader',resource='slips',
                snapshot='initial',version=1)
            act(db,'mirror','page_accepted','page',op='page',session='session',snapshot='initial',
                page=1,last_page=1,items=[{'name':name,'uid':f'{name}-uid'}])
            act(db,'mirror','snapshot_trusted','finish',op='finish',session='session')
        else:
            act(db,'mirror','mirror_advanced',f'apply-{version}',op='apply',session='session',
                resource_version=f'source-{version}')


def evidence(db):
    facts = rows(db, """
        SELECT m.name, m.version, h.body FROM mirror_entries m
        JOIN resource_versions h ON h.uid=m.uid AND h.name=m.name AND h.version=m.version
        WHERE m.consumer='reader' AND m.status='visible' ORDER BY m.version
    """)
    settings = next(json.loads(fact['body']) for fact in facts if fact['name']=='settings')
    slips = [json.loads(fact['body']) for fact in facts if fact['name'].startswith('lane-')]
    return settings, slips


def accepted(settings, slips, tape, mode):
    if (len(tape)!=settings['size'] or tape[0]!=settings['first'] or
            not all(0<=value<=settings['ceiling'] for value in tape) or
            any(abs(a-b)>settings['step_limit'] for a,b in zip(tape,tape[1:]))):
        return 'bad_tape', {}
    if mode!='archive' and tape[-1]!=settings['repair_last']:
        return 'tap_mismatch', {}
    residue = {}
    for lane, start, stop, printed in slips:
        residue.setdefault(lane,[]).append(sum(tape[start:stop])-printed)
    if any(residue['hard']):
        return 'hard_mismatch', residue
    if mode=='archive':
        return ('tape_accepted' if not any(n for values in residue.values() for n in values) else 'archive_mismatch'), residue
    adjustable = [values for key,values in residue.items() if key!='hard']
    if any(abs(n)>1 for values in adjustable for n in values):
        return 'offset_range',residue
    if mode=='repair' and (any(len(set(values))!=1 for values in adjustable) or
                           sum(any(values) for values in adjustable)>1):
        return 'shared_head_mismatch',residue
    return 'tape_accepted',residue


def print_tape(db, path, tape, mode):
    settings, slips = evidence(db)
    status,residues = accepted(settings,slips,tape,mode)
    with closing(sqlite3.connect(path)) as output:
        with output:
            output.execute('CREATE TABLE tape(tick INTEGER PRIMARY KEY, level INTEGER)')
            if status=='tape_accepted':
                output.executemany('INSERT INTO tape VALUES(?,?)', enumerate(tape))
    with closing(sqlite3.connect(path)) as cold:
        values=[row[0] for row in cold.execute('SELECT level FROM tape ORDER BY tick')]
    return {'decision':status,'residues':residues,'cold_tape':values, 'slips':slips}


def audit(fixture, directory):
    cases=[('archive','archive','archive',False), ('repair','repair','repair',False),
           ('ordinary_writes_wrong_tape','conventional','conventional',False),
           ('ordinary_fails_repair_reader','repair','conventional',False),
           ('changed_source','repair','repair',True)]
    data={}
    for label,mode,paper,moved in cases:
        path=directory/f'{label}.sqlite'
        with closing(connect(path)) as db:
            plant(db,fixture,moved)
            tape=fixture['paper'][paper]
            data[label]=print_tape(db,directory/f'{label}-device.sqlite',tape,mode)
        data[label]['replay']=replay(path)
    assert data['archive']['cold_tape']==[1,2,1,2,2,0]
    assert data['repair']['cold_tape']==[1,3,1,2,1,1]
    assert data['repair']['residues']['x']==[1,1,1]
    assert data['ordinary_writes_wrong_tape']['cold_tape']==[1,2,1,2,1,1]
    assert data['ordinary_fails_repair_reader']['residues']['x']==[0,0,0]
    assert data['ordinary_fails_repair_reader']['residues']['y']==[-1,0]
    assert data['ordinary_fails_repair_reader']['decision']=='shared_head_mismatch'
    assert data['ordinary_fails_repair_reader']['cold_tape']==[]
    assert data['changed_source']['residues']['x']==[0,1,1]
    assert data['changed_source']['cold_tape']==[]
    assert all(item['replay']['verified'] for item in data.values())
    return data


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('fixture',type=Path)
    fixture=json.loads(parser.parse_args().fixture.read_text(encoding='utf-8'))
    with TemporaryDirectory() as directory:
        print(json.dumps(audit(fixture,Path(directory)),sort_keys=True))


if __name__=='__main__':
    main()
