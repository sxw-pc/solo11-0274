"""Consume hand-aligned, synthetic incident logs using actual Watch delivery."""
import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from .store import connect, replay, rows, run


def apply(db, command, expected, event, **fields):
    observed=run(db,command,dict(event_id=event,id=event,**fields))['decision']
    assert observed==expected,(event,observed)


def plant(db, fixture, changed):
    for version,(tick,code) in enumerate(fixture['source'],1):
        event=f'sample-{version}'
        if changed and version==3:
            tick+=2
        apply(db,'history','version_written',event,op='write',version=version,name='rack',uid='rack-one',
              action='put',body=json.dumps([tick,code]))
        apply(db,'history','event_delivered',f'delivery-{version}',op='deliver',version=version,
              consumer='records',resource='racks',resource_version=event)
        if version==1:
            apply(db,'mirror','sync_started','counter',op='start',consumer='records',resource='racks',
                  snapshot='racks-one',version=1)
            apply(db,'mirror','page_accepted','page',op='page',session='counter',snapshot='racks-one',
                  page=1,last_page=1,items=[{'name':'rack','uid':'rack-one'}])
            apply(db,'mirror','snapshot_trusted','closed',op='finish',session='counter')
        else:
            apply(db,'mirror','mirror_advanced',f'echo-{version}',op='apply',session='counter',resource_version=event)
    apply(db,'history','bookmark_trusted','head',op='bookmark',consumer='records',version=len(fixture['source']))


def witnesses(db):
    return {row['version']:json.loads(row['body']) for row in rows(db,"""
       SELECT h.version, h.body FROM resource_versions h
       JOIN watch_events e ON e.resource=h.id AND e.version=h.version AND e.consumer='records'
       JOIN bookmarks b ON b.consumer=e.consumer AND b.id='head' AND b.status='trusted' AND e.version<=b.version
       JOIN mirror_entries m ON m.consumer=e.consumer AND m.name=h.name AND m.uid=h.uid AND h.version<=m.version
       WHERE e.status='delivered' AND m.status='visible' AND h.action='put'
       ORDER BY h.version
    """)}


def nearest(fixture, available):
    return {key:max(v for v,(t,s) in available.items() if code==s and lo<=t<=hi)
            for key,(code,lo,hi) in fixture['logs'].items()}


def validate(fixture, available, paper, mode):
    for label,(code,lo,hi) in fixture['logs'].items():
        tick,seen=available[paper[label]]
        if seen!=code or not lo<=tick<=hi:
            return 'wrong_observation'
    for start,stop,lo,hi in fixture['lanes']:
        elapsed=available[paper[stop]][0]-available[paper[start]][0]
        if not lo<=elapsed<=hi or paper[stop]<=paper[start]:
            return 'episode_bad_duration'
    if mode=='separate' and len(set(paper.values()))!=len(paper):
        return 'independent_source_reused'
    if mode=='echo' and any(paper[a]!=paper[b] for a,b in fixture['echo']):
        return 'echo_sources_differ'
    return 'incident_written'


def issue(fixture, available, paper, mode, path):
    decision=validate(fixture,available,paper,mode)
    with closing(sqlite3.connect(path)) as output:
        with output:
            output.execute('CREATE TABLE attribution(note TEXT PRIMARY KEY, source_version INTEGER)')
            if decision=='incident_written':
                output.executemany('INSERT INTO attribution VALUES(?,?)',sorted(paper.items()))
    with closing(sqlite3.connect(path)) as cold:
        readback=[list(row) for row in cold.execute('SELECT note,source_version FROM attribution ORDER BY note')]
    return {'decision':decision,'cold_attribution':readback,'assignment':paper,'source':available}


def audit(fixture, directory):
    data={}
    for label, mode, variant in [('separate','separate',False),('echo','echo',False),
                                 ('ordinary_journal','unchecked',False),('ordinary_live_check','separate',False),
                                 ('changed_history','separate',True)]:
        path=directory/f'{label}.sqlite'
        with closing(connect(path)) as db:
            plant(db,fixture,variant)
            available=witnesses(db)
            paper=nearest(fixture,available) if label.startswith('ordinary') else fixture['papers'][mode]
            data[label]=issue(fixture,available,paper,mode,directory/f'{label}-report.sqlite')
        data[label]['replay']=replay(path)
    assert data['separate']['cold_attribution']==[['alpha-end',3],['alpha-start',1],['beta-end',4],['beta-start',2]]
    assert data['echo']['cold_attribution']==[['alpha-end',4],['alpha-start',2],['beta-end',4],['beta-start',2]]
    assert data['ordinary_journal']['cold_attribution']==data['echo']['cold_attribution']
    assert data['ordinary_live_check']['decision']=='independent_source_reused'
    assert data['ordinary_live_check']['cold_attribution']==[]
    assert data['changed_history']['decision']=='episode_bad_duration'
    assert data['changed_history']['cold_attribution']==[]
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
