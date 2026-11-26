import json,tempfile,unittest
from pathlib import Path
import watchcourt
from watchcourt.store import connect,run,replay,one,rows

ROOT=Path(__file__).resolve().parents[1]
class SourceTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.path=Path(self.tmp.name)/'db.sqlite';self.db=connect(str(self.path))
    def tearDown(self):self.db.close();self.tmp.cleanup()
    def apply(self,command,kind):
        values=json.loads((ROOT/'fixtures'/f'{command}_{kind}.json').read_text(encoding='utf-8'))
        return [run(self.db,command,x) for x in values]
    def normal(self):
        for command in ['history', 'mirror', 'gate']:self.apply(command,'normal')
    def test_six_fixtures_change_business_outcomes(self):
        actual=[]
        for command in ['history', 'mirror', 'gate']:actual += [x['decision'] for x in self.apply(command,'normal')]
        for command in ['history', 'mirror', 'gate']:actual += [x['decision'] for x in self.apply(command,'failure')]
        self.assertEqual(actual,['version_written', 'version_written', 'event_delivered', 'event_delivered', 'bookmark_trusted', 'sync_started', 'page_accepted', 'snapshot_trusted', 'intent_ready', 'observation_trusted', 'action_executed', 'history_compacted', 'history_gone', 'page_denied', 'intent_blocked', 'observation_blocked', 'execution_blocked'])
        report=replay(str(self.path));self.assertTrue(report['verified'],report['divergences'])
    def test_demo_path_replay_and_identity_conflict(self):
        path=json.loads((ROOT/'fixtures'/'path.json').read_text(encoding='utf-8'))
        for item in path:run(self.db,item['command'],item['input'])
        self.assertEqual(replay(str(self.path))['decisions'],len(path))
        first=path[0];self.assertEqual(run(self.db,first['command'],first['input'])['decision'],'version_written')
        self.assertEqual(run(self.db,first['command'],dict(first['input'],op='unknown'))['decision'],'event_identity_conflict')
    def test_module_is_local(self):
        print('module_file',watchcourt.__file__)
        self.assertEqual(Path(watchcourt.__file__).resolve().parents[1],ROOT)

    def test_gap_blocks_reconciliation(self):
        self.normal();self.apply('history','failure')
        self.assertEqual(one(self.db,"SELECT status FROM sync_sessions WHERE id='s1'")['status'],'gap')
        self.assertEqual(run(self.db,'gate',{'event_id':'late-intent','op':'intent','id':'late-intent','consumer':'ctrl','name':'work','uid':'u1','action':'delete','session':'s1'})['decision'],'intent_blocked')
    def test_first_watch_event_cannot_skip_initial_version(self):
        self.apply('history','normal')
        self.assertEqual(run(self.db,'history',{'event_id':'skip','op':'deliver','id':'skip','consumer':'new','resource':'workloads','resource_version':'h2','version':2})['decision'],'watch_gap')
        self.assertEqual(run(self.db,'history',{'event_id':'skip-bookmark','op':'bookmark','id':'skip-bookmark','consumer':'new','version':2})['decision'],'bookmark_unproven')
    def test_new_snapshot_recovers_after_compaction(self):
        self.normal();self.apply('history','failure')
        run(self.db,'mirror',{'event_id':'s2','op':'start','id':'s2','consumer':'ctrl','resource':'workloads','snapshot':'snap4','version':4})
        run(self.db,'mirror',{'event_id':'pg2','op':'page','id':'pg2','session':'s2','snapshot':'snap4','page':1,'last_page':1,'items':[{'name':'work','uid':'u1'}]})
        self.assertEqual(run(self.db,'mirror',{'event_id':'fin2','op':'finish','session':'s2'})['decision'],'snapshot_trusted')
        self.assertEqual(run(self.db,'gate',{'event_id':'g-new','op':'intent','id':'g-new','consumer':'ctrl','name':'work','uid':'u1','action':'scale_down','session':'s2'})['decision'],'intent_ready')
        self.assertEqual(run(self.db,'gate',{'event_id':'pr-new','op':'prove','id':'pr-new','intent':'g-new'})['decision'],'observation_trusted')
        self.assertEqual(run(self.db,'gate',{'event_id':'ex-new','op':'execute','id':'ex-new','intent':'g-new','proof':'pr-new','uid':'u1','result':'scaled'})['decision'],'action_executed')
    def test_partial_new_snapshot_cannot_poison_trusted_mirror(self):
        self.normal()
        run(self.db,'mirror',{'event_id':'s2-partial','op':'start','id':'s2-partial','consumer':'ctrl','resource':'workloads','snapshot':'snap2b','version':2})
        self.assertEqual(run(self.db,'mirror',{'event_id':'page-partial','op':'page','id':'page-partial','session':'s2-partial','snapshot':'snap2b','page':1,'last_page':2,'items':[{'name':'work','uid':'forged'}]})['decision'],'page_accepted')
        self.assertEqual(one(self.db,"SELECT uid FROM mirror_entries WHERE consumer='ctrl' AND name='work'")['uid'],'u1')
        self.assertEqual(run(self.db,'gate',{'event_id':'forged-intent','op':'intent','id':'forged-intent','consumer':'ctrl','name':'work','uid':'forged','action':'delete','session':'s1'})['decision'],'intent_blocked')
        self.assertEqual(run(self.db,'mirror',{'event_id':'page-two','op':'page','id':'page-two','session':'s2-partial','snapshot':'snap2b','page':2,'last_page':2,'items':[]})['decision'],'page_accepted')
        self.assertEqual(run(self.db,'mirror',{'event_id':'finish-forged','op':'finish','session':'s2-partial'})['decision'],'snapshot_source_mismatch')
    def test_increment_requires_delivered_watch_evidence(self):
        self.apply('history','normal');self.apply('mirror','normal')
        run(self.db,'history',{'event_id':'h3','op':'write','id':'h3','name':'work','uid':'u1','version':3,'action':'put','body':'c'})
        self.assertEqual(run(self.db,'mirror',{'event_id':'apply-without-watch','op':'apply','session':'s1','resource_version':'h3'})['decision'],'increment_gap')
        run(self.db,'history',{'event_id':'e3','op':'deliver','id':'e3','consumer':'ctrl','resource':'workloads','resource_version':'h3','version':3})
        self.assertEqual(run(self.db,'mirror',{'event_id':'apply-with-watch','op':'apply','session':'s1','resource_version':'h3'})['decision'],'mirror_advanced')
        self.assertEqual(one(self.db,"SELECT cursor FROM sync_sessions WHERE id='s1'")['cursor'],3)

