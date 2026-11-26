from .store import one
SCHEMA='''
CREATE TABLE IF NOT EXISTS reconcile_intents(id TEXT PRIMARY KEY,consumer TEXT,name TEXT,uid TEXT,action TEXT,session TEXT,version INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS observation_proofs(id TEXT PRIMARY KEY,intent TEXT,session TEXT,version INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS execution_receipts(id TEXT PRIMARY KEY,intent TEXT,uid TEXT,version INTEGER,result TEXT,status TEXT);
'''
def handle(db,x):
    op=x['op']
    if op=='intent':
        s=one(db,'SELECT * FROM sync_sessions WHERE id=?',(x['session'],))
        m=one(db,'SELECT * FROM mirror_entries WHERE consumer=? AND name=?',(x['consumer'],x['name']))
        status='ready' if s and s['status']=='trusted' and m and m['uid']==x['uid'] and m['status']=='visible' else 'blocked'
        db.execute('INSERT INTO reconcile_intents VALUES(?,?,?,?,?,?,?,?)',(x['id'],x['consumer'],x['name'],x['uid'],x['action'],x['session'],s['cursor'] if s else -1,status))
        return {'decision':'intent_'+status}
    if op=='prove':
        i=one(db,'SELECT * FROM reconcile_intents WHERE id=?',(x['intent'],))
        s=one(db,'SELECT * FROM sync_sessions WHERE id=?',(i['session'],)) if i else None
        mark=one(db,'SELECT MAX(through) v FROM compact_marks WHERE resource=?',(s['resource'],)) if s else None
        status='trusted' if i and i['status']=='ready' and s and s['status']=='trusted' and s['cursor']>=i['version'] and (mark['v'] is None or s['cursor']>=mark['v']) else 'blocked'
        db.execute('INSERT INTO observation_proofs VALUES(?,?,?,?,?)',(x['id'],x['intent'],i['session'] if i else '',s['cursor'] if s else -1,status))
        return {'decision':'observation_'+status}
    if op=='execute':
        i=one(db,'SELECT * FROM reconcile_intents WHERE id=?',(x['intent'],))
        p=one(db,'SELECT * FROM observation_proofs WHERE id=?',(x['proof'],))
        s=one(db,'SELECT * FROM sync_sessions WHERE id=?',(i['session'],)) if i else None
        m=one(db,'SELECT * FROM mirror_entries WHERE consumer=? AND name=?',(i['consumer'],i['name'])) if i else None
        if not i or not p or not s or not m or p['intent']!=i['id'] or p['status']!='trusted' or s['status']!='trusted' or s['cursor']!=p['version'] or m['uid']!=i['uid'] or x['uid']!=i['uid']:return {'decision':'execution_blocked'}
        db.execute('INSERT INTO execution_receipts VALUES(?,?,?,?,?,?)',(x['id'],i['id'],x['uid'],p['version'],x['result'],'accepted'))
        return {'decision':'action_executed'}
    return {'decision':'unknown_operation'}
