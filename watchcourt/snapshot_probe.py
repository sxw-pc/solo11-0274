"""Run a bounded synthetic history through native mirror and gate operations."""

import argparse
from contextlib import closing
import json
from pathlib import Path

from .store import connect, rows, run

# Verification statements issued by mirror finish against the source view.
# The cache read is the authoritative range witness; point lookups only cover
# names whose newest write crosses the authorization boundary.
CACHE_QUERY = 'SELECT * FROM source_latest'
BOUND_QUERY = 'SELECT * FROM resource_versions WHERE name=? AND version<=? ORDER BY version DESC LIMIT 1'
TRACE_PREFIXES = (CACHE_QUERY, BOUND_QUERY.split('?')[0].rstrip())


def operation(db, command, event_id, op, **fields):
    return run(db, command, dict(fields, event_id=event_id, id=event_id, op=op))


def history_write(db, version, name, uid, action='put'):
    return operation(db, 'history', f'h{version}', 'write', version=version,
                     name=name, uid=uid, action=action)


def close_snapshot(db, receiver, cut, items):
    consumer = receiver['consumer']
    session = f'snapshot-{consumer}'
    operation(db, 'mirror', session, 'start', consumer=consumer,
              resource='workloads', snapshot=session, version=cut)
    operation(db, 'mirror', f'page-{consumer}', 'page', session=session,
              snapshot=session, page=1, last_page=1, items=items)
    traffic = []
    ticks = []
    db.set_progress_handler(lambda: ticks.append(1) or 0, 10)
    db.set_trace_callback(traffic.append)
    try:
        finish = operation(db, 'mirror', f'finish-{consumer}', 'finish', session=session)
    finally:
        db.set_trace_callback(None)
        db.set_progress_handler(None, 0)
    views = rows(db, 'SELECT name,uid,version FROM mirror_entries WHERE consumer=? ORDER BY name',
                 (consumer,))
    # Count rows actually returned by the verification statements, re-executing
    # the captured (expanded) SQL rather than guessing from table sizes.
    history_rows = 0
    for statement in traffic:
        if statement.startswith(TRACE_PREFIXES):
            history_rows += len(rows(db, statement))
    intent = f'intent-{consumer}'
    proof = f'proof-{consumer}'
    operation(db, 'gate', intent, 'intent', consumer=consumer, name=receiver['target'],
              uid=receiver['uid'], action='sample', session=session)
    observed = operation(db, 'gate', proof, 'prove', intent=intent)
    executed = operation(db, 'gate', f'execution-{consumer}', 'execute',
                         intent=intent, proof=proof, uid=receiver['uid'], result='sampled')
    return {'finish': finish, 'view': views, 'observation': observed,
            'execution': executed, 'source_rows': history_rows, 'finish_vm_ticks': len(ticks)}


def latest_then_cut(db, cut):
    """Evidence for reducing to each current name and filtering versions afterward."""
    newest = {}
    for row in rows(db, 'SELECT * FROM resource_versions ORDER BY version'):
        newest[row['name']] = row
    return [{'name': item['name'], 'uid': item['uid']}
            for item in newest.values() if item['version'] <= cut and item['action'] != 'delete']


def probe(path, fixture):
    n = fixture['repeated_updates']
    with closing(connect(path)) as db:
        for version in range(1, n + 1):
            history_write(db, version, 'quiet', 'q')
        history_write(db, n + 1, 'target', 'old')
        history_write(db, n + 2, 'spare', 'p')
        history_write(db, n + 3, 'target', 'old', 'delete')
        history_write(db, n + 4, 'spare', 'p', 'delete')
        history_write(db, n + 5, 'target', 'new')
        results = {}
        for receiver in fixture['receivers']:
            cut = n + receiver['cut_offset']
            results[receiver['consumer']] = close_snapshot(db, receiver, cut, receiver['items'])
        older = fixture['receivers'][0]
        bad = dict(older, consumer='latest-only')
        cut = n + older['cut_offset']
        results['latest_then_cut'] = close_snapshot(db, bad, cut, latest_then_cut(db, cut))
        return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('fixture', type=Path)
    parser.add_argument('database', type=Path)
    args = parser.parse_args()
    if args.database.exists():
        parser.error('database must be new')
    data = json.loads(args.fixture.read_text(encoding='utf-8'))
    print(json.dumps(probe(args.database, data), sort_keys=True))


if __name__ == '__main__':
    main()
