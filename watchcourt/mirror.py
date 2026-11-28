from .store import one,rows
SCHEMA='''
CREATE TABLE IF NOT EXISTS sync_sessions(id TEXT PRIMARY KEY,consumer TEXT,resource TEXT,snapshot TEXT,base_version INTEGER,cursor INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS snapshot_pages(id TEXT PRIMARY KEY,session TEXT,snapshot TEXT,page INTEGER,last_page INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS snapshot_items(session TEXT,name TEXT,uid TEXT,version INTEGER,PRIMARY KEY(session,name));
CREATE TABLE IF NOT EXISTS mirror_entries(id TEXT PRIMARY KEY,consumer TEXT,name TEXT,uid TEXT,version INTEGER,status TEXT);
'''
def handle(db,x):
    op=x['op']
    if op=='start':
        db.execute("UPDATE sync_sessions SET status='superseded' WHERE consumer=? AND resource=? AND status='trusted'",(x['consumer'],x['resource']))
        db.execute('INSERT INTO sync_sessions VALUES(?,?,?,?,?,?,?)',(x['id'],x['consumer'],x['resource'],x['snapshot'],x['version'],x['version'],'syncing'))
        return {'decision':'sync_started'}
    if op=='page':
        s=one(db,'SELECT * FROM sync_sessions WHERE id=?',(x['session'],))
        if not s or s['status']!='syncing' or x['snapshot']!=s['snapshot'] or x['page']<1 or x['last_page']<x['page']:
            return {'decision':'page_denied'}
        if one(db,'SELECT 1 FROM snapshot_pages WHERE session=? AND page=?',(x['session'],x['page'])):return {'decision':'page_duplicate'}
        names=[item['name'] for item in x['items']]
        if len(set(names))!=len(names) or any(one(db,'SELECT 1 FROM snapshot_items WHERE session=? AND name=?',(s['id'],name)) for name in names):return {'decision':'duplicate_snapshot_item'}
        db.execute('INSERT INTO snapshot_pages VALUES(?,?,?,?,?,?)',(x['id'],x['session'],x['snapshot'],x['page'],x['last_page'],'accepted'))
        for item in x['items']:
            db.execute('INSERT INTO snapshot_items VALUES(?,?,?,?)',(s['id'],item['name'],item['uid'],s['base_version']))
        return {'decision':'page_accepted'}
    if op=='finish':
        s=one(db,'SELECT * FROM sync_sessions WHERE id=?',(x['session'],))
        pages=rows(db,'SELECT * FROM snapshot_pages WHERE session=?',(x['session'],))
        if not s or s['status']!='syncing' or not pages or sorted(p['page'] for p in pages)!=list(range(1,max(p['last_page'] for p in pages)+1)) or len({p['last_page'] for p in pages})!=1:return {'decision':'snapshot_incomplete'}
        # The per-name cache is the authoritative name universe at this transaction
        # view: names whose latest row is inside the boundary are proven present or
        # deleted without touching the raw history. Only names whose newest write
        # crosses the cut need a bounded point lookup into resource_versions.
        latest={}
        over_boundary=[]
        for item in rows(db,'SELECT * FROM source_latest'):
            if item['version']<=s['base_version']:
                latest[item['name']]=item
            else:
                over_boundary.append(item['name'])
        for name in over_boundary:
            item=one(db,'SELECT * FROM resource_versions WHERE name=? AND version<=? ORDER BY version DESC LIMIT 1',(name,s['base_version']))
            if item:latest[name]=item
        expected={name:item['uid'] for name,item in latest.items() if item['action']!='delete'}
        actual={item['name']:item['uid'] for item in rows(db,'SELECT * FROM snapshot_items WHERE session=?',(s['id'],))}
        if actual!=expected:return {'decision':'snapshot_source_mismatch'}
        db.execute('DELETE FROM mirror_entries WHERE consumer=?',(s['consumer'],))
        for name,uid in actual.items():
            db.execute('INSERT INTO mirror_entries VALUES(?,?,?,?,?,?)',(s['consumer']+':'+name,s['consumer'],name,uid,s['base_version'],'visible'))
        db.execute("UPDATE sync_sessions SET status='trusted' WHERE id=?",(s['id'],))
        return {'decision':'snapshot_trusted'}
    if op=='apply':
        s=one(db,'SELECT * FROM sync_sessions WHERE id=?',(x['session'],))
        e=one(db,'SELECT * FROM resource_versions WHERE id=?',(x['resource_version'],))
        mark=one(db,'SELECT MAX(through) v FROM compact_marks WHERE resource=?',(s['resource'],)) if s else None
        delivered=one(db,"SELECT 1 FROM watch_events WHERE consumer=? AND version=? AND resource=? AND status='delivered'",(s['consumer'],e['version'],e['id'])) if s and e else None
        if not s or not e or not delivered or s['status']!='trusted' or (mark['v'] is not None and s['cursor']<mark['v']) or e['version']!=s['cursor']+1:return {'decision':'increment_gap'}
        db.execute('UPDATE sync_sessions SET cursor=? WHERE id=?',(e['version'],s['id']))
        if e['action']=='delete':db.execute("UPDATE mirror_entries SET status='deleted',version=? WHERE consumer=? AND name=? AND uid=?",(e['version'],s['consumer'],e['name'],e['uid']))
        else:db.execute('INSERT INTO mirror_entries VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET uid=excluded.uid,version=excluded.version,status=excluded.status',(s['consumer']+':'+e['name'],s['consumer'],e['name'],e['uid'],e['version'],'visible'))
        return {'decision':'mirror_advanced'}
    return {'decision':'unknown_operation'}
