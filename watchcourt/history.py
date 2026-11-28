from .store import one
SCHEMA='''
CREATE TABLE IF NOT EXISTS resource_versions(id TEXT PRIMARY KEY,name TEXT,uid TEXT,version INTEGER,action TEXT,body TEXT);
CREATE TABLE IF NOT EXISTS watch_events(id TEXT PRIMARY KEY,consumer TEXT,version INTEGER,resource TEXT,status TEXT);
CREATE TABLE IF NOT EXISTS compact_marks(id TEXT PRIMARY KEY,resource TEXT,through INTEGER,at INTEGER);
CREATE TABLE IF NOT EXISTS bookmarks(id TEXT PRIMARY KEY,consumer TEXT,version INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS source_latest(name TEXT PRIMARY KEY,uid TEXT,version INTEGER,action TEXT);
CREATE INDEX IF NOT EXISTS idx_source_latest_version ON source_latest(version);
CREATE INDEX IF NOT EXISTS idx_resource_versions_name_version ON resource_versions(name,version);
'''
def handle(db,x):
    op=x['op']
    if op=='write':
        prior=one(db,'SELECT MAX(version) v FROM resource_versions')
        if prior['v'] is not None and x['version']<=prior['v']:return {'decision':'stale_version'}
        db.execute('INSERT INTO resource_versions VALUES(?,?,?,?,?,?)',(x['id'],x['name'],x['uid'],x['version'],x['action'],x.get('body','')))
        # Keep the per-name latest row in the same transaction view as the write itself.
        db.execute('INSERT INTO source_latest(name,uid,version,action) VALUES(?,?,?,?) ON CONFLICT(name) DO UPDATE SET uid=excluded.uid,version=excluded.version,action=excluded.action',(x['name'],x['uid'],x['version'],x['action']))
        return {'decision':'version_written'}
    if op=='compact':
        prior=one(db,'SELECT MAX(through) v FROM compact_marks WHERE resource=?',(x['resource'],))
        if prior['v'] is not None and x['through']<=prior['v']:return {'decision':'stale_compaction'}
        db.execute('INSERT INTO compact_marks VALUES(?,?,?,?)',(x['id'],x['resource'],x['through'],x['at']))
        db.execute("UPDATE sync_sessions SET status='gap' WHERE resource=? AND cursor<? AND status='trusted'",(x['resource'],x['through']))
        return {'decision':'history_compacted'}
    if op=='deliver':
        mark=one(db,'SELECT MAX(through) v FROM compact_marks WHERE resource=?',(x['resource'],))
        if mark['v'] is not None and x['version']<=mark['v']:return {'decision':'history_gone'}
        event=one(db,'SELECT * FROM resource_versions WHERE id=?',(x['resource_version'],))
        if not event or event['version']!=x['version']:return {'decision':'unknown_version'}
        prior=one(db,'SELECT MAX(version) v FROM watch_events WHERE consumer=?',(x['consumer'],))
        status='gap' if (prior['v'] is None and x['version']!=1) or (prior['v'] is not None and x['version']>prior['v']+1) else 'delivered'
        db.execute('INSERT INTO watch_events VALUES(?,?,?,?,?)',(x['id'],x['consumer'],x['version'],event['id'],status))
        return {'decision':'watch_gap' if status=='gap' else 'event_delivered'}
    if op=='bookmark':
        seen=one(db,'SELECT MAX(version) v FROM watch_events WHERE consumer=? AND status="delivered"',(x['consumer'],))
        status='trusted' if seen['v'] is not None and x['version']<=seen['v'] else 'unproven'
        db.execute('INSERT INTO bookmarks VALUES(?,?,?,?)',(x['id'],x['consumer'],x['version'],status))
        return {'decision':'bookmark_'+status}
    return {'decision':'unknown_operation'}
