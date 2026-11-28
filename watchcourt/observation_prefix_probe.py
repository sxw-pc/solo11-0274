"""Replay delivered native Watch observations and check an offered common causal prefix."""

import argparse
import json
import sqlite3
from contextlib import closing
from itertools import combinations, takewhile
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import connect, replay, rows, run


def event(db, command, op, key, decision, **values):
    got=run(db,command,dict(event_id=key,id=key,op=op,**values))['decision']
    assert got==decision,(key,got)


def native(db, fixture, route, changed):
    for version, ident in enumerate(fixture[route],1):
        action=dict(fixture['actions'][ident],ident=ident)
        if changed and ident=='y':
            action['reads']=['B']
        event(db,'history','write','source-'+ident,'version_written',version=version,
              name=action['primary'],uid='uid-'+ident,action='put',body=json.dumps(action))
        event(db,'history','deliver','delivered-'+ident,'event_delivered',
              consumer='bench',resource='telemetry',version=version,resource_version='source-'+ident)
    event(db,'history','bookmark','end','bookmark_trusted',consumer='bench',version=len(fixture[route]))
    return [json.loads(row['body']) for row in rows(db,"""
        SELECT h.body FROM resource_versions h JOIN watch_events w ON w.resource=h.id
        JOIN bookmarks b ON b.consumer=w.consumer AND b.version>=w.version
        WHERE b.id='end' AND b.status='trusted' AND w.status='delivered' ORDER BY w.version
    """)]


def publications(order):
    memory={}
    out={}
    for action in order:
        out[action['ident']]=[memory.get(key,0) for key in action['reads']]
        memory.update(action['writes'])
    return out


def conflicts(first, second):
    left=set(first['writes'])
    right=set(second['writes'])
    return bool(left & (right | set(second['reads'])) or right & set(first['reads']))


def primary_grouping(left, right):
    def projection(trace):
        result={}
        for action in trace:
            result.setdefault(action['primary'],[]).append(action['ident'])
        return result
    return sorted(action['ident'] for action in left) if projection(left)==projection(right) else []


def prefix_allowed(trace, proposed):
    offered={ident:index for index,ident in enumerate(proposed)}
    for earlier,later in combinations(trace, 2):
        if later['ident'] in offered and conflicts(earlier,later):
            if earlier['ident'] not in offered or offered[earlier['ident']]>offered[later['ident']]:
                return False
    return True


def publish(path, left, right, program, contract):
    comparable={action['ident']:action for action in left}
    left_out,right_out=publications(left),publications(right)
    verdict='prefix_published'
    if contract=='strict':
        if any([action['ident'] for action in seq[:len(program)]]!=program for seq in (left,right)):
            verdict='literal_order'
    if contract=='semantic':
        if any(left_out[key]!=right_out[key] for key in program):
            verdict='observed_state_mismatch'
        elif not prefix_allowed(left,program) or not prefix_allowed(right,program):
            verdict='causal_order'
    data=dict(sequence=program,reads={key:left_out[key] for key in program},
              sources=[[key,'source-'+key,'delivered-'+key] for key in program],
              decision=verdict)
    assert len(program)==len(set(program)) and all(key in comparable for key in program)
    with closing(sqlite3.connect(path)) as cabinet:
        with cabinet:
            cabinet.execute('CREATE TABLE report(value TEXT)')
            if verdict=='prefix_published':
                cabinet.execute('INSERT INTO report VALUES(?)',(json.dumps(data),))
    with closing(sqlite3.connect(path)) as cold:
        actual=[json.loads(row[0]) for row in cold.execute('SELECT value FROM report')]
    return dict(decision=verdict, attempted=program, cold=actual, left_y=left_out['y'],right_y=right_out['y'])


def audit(fixture, folder):
    results={}
    for label,contract,offered,changed in (
        ('strict','strict',None,False),
        ('semantic','semantic',fixture['watchable'],False),
        ('ordinary-diagnostic','projection',None,False),
        ('ordinary-applied','semantic',None,False),
        ('changed','semantic',fixture['revised_watchable'],True),
    ):
        traces=[]
        replays=[]
        for route in ('left','right'):
            path=folder/f'{label}-{route}-native.sqlite'
            with closing(connect(path)) as db:
                traces.append(native(db,fixture,route,changed))
            replays.append(replay(path))
        left,right=traces
        if offered is None:
            if contract=='strict':
                offered=[a['ident'] for a,b in takewhile(lambda ab: ab[0]==ab[1],zip(left,right))]
            else:
                offered=primary_grouping(left,right)
        entry=publish(folder/f'{label}-cabinet.sqlite',left,right,offered,contract)
        entry['replays']=replays
        results[label]=entry
    assert results['strict']['cold'][0]['sequence']==[]
    assert results['semantic']['cold'][0]['sequence']==['a','b','z']
    assert results['semantic']['cold'][0]['reads']['z']==[4,5]
    assert results['ordinary-diagnostic']['cold'][0]['sequence']==['a','b','x','y','z']
    assert results['ordinary-applied']['decision']=='observed_state_mismatch'
    assert (results['ordinary-applied']['left_y'],results['ordinary-applied']['right_y'])==([9],[0])
    assert results['ordinary-applied']['cold']==[]
    assert results['changed']['cold'][0]['sequence']==['a','b','x','y','z']
    assert (results['changed']['left_y'],results['changed']['right_y'])==([0],[0])
    assert all(receipt['verified'] for entry in results.values() for receipt in entry['replays'])
    return results


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('fixture',type=Path)
    f=json.loads(parser.parse_args().fixture.read_text(encoding='utf-8-sig'))
    with TemporaryDirectory() as directory:
        print(json.dumps(audit(f,Path(directory)),sort_keys=True))


if __name__=='__main__':
    main()
