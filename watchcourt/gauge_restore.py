"""Offline recovery of a complete playable gauge band from delivered sum slips.

The picker lost the per-tick readings.  What survives is a batch of sum slips
that were actually written to the version ledger and then advanced through the
mirror by a Watch delivery.  Every slip is ``[head, start, stop, printed]`` with
a zero-based half-open ``[start, stop)`` window.  A band is a list of ticks that
must be integers in ``0..3``, may change by at most two between neighbours and
starts at the true first reading ``1``.

Two authorizations are modelled:

``archive``
    Replay the sealed sheet without any later calibration: every slip, hard or
    soft, must have residue ``0``.

``conventional``
    The ordinary repair-board check: hard slips are exact and every soft slip
    is independently allowed a residue in the closed interval ``[-1, 1]``.  The
    last tick must equal the independently re-read ``repair_last``.

``repair``
    A single misaligned head is authorised: every slip belonging to one head
    must share the same integer compensation in ``[-1, 1]``, and at most one
    head may carry a non-zero value.  Hard slips stay exact and the last tick
    must equal ``repair_last``.

In every mode the lexicographically first band in tick order is selected.  A
band is only persisted when it is complete; a missing or unsatisfiable batch
never leaves partial ticks behind.
"""
import json
import sqlite3
from contextlib import closing

MAX_TICKS = 32
MAX_SLIPS = 96
MAX_HEADS = 4
MAX_LEVEL = 3
MAX_STEP = 2
MODES = ('archive', 'conventional', 'repair')

SCHEMA = '''
CREATE TABLE IF NOT EXISTS gauge_bands(
    id TEXT PRIMARY KEY, consumer TEXT, mode TEXT, size INTEGER,
    decision TEXT, tape TEXT, residues TEXT, heads TEXT);
CREATE TABLE IF NOT EXISTS gauge_ticks(
    band TEXT, tick INTEGER, level INTEGER, PRIMARY KEY(band, tick));
CREATE TABLE IF NOT EXISTS gauge_slips(
    band TEXT, ordinal INTEGER, lane TEXT, start INTEGER, stop INTEGER,
    printed INTEGER, residue INTEGER, source TEXT, version INTEGER,
    PRIMARY KEY(band, ordinal));
CREATE TABLE IF NOT EXISTS gauge_heads(
    band TEXT, lane TEXT, compensation INTEGER, PRIMARY KEY(band, lane));
'''


class BadSettings(ValueError):
    pass


class BadSlips(ValueError):
    pass


class ScopeExceeded(ValueError):
    pass


def _int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def parse_settings(raw):
    if not isinstance(raw, dict):
        raise BadSettings('settings is not an object')
    size = raw.get('size')
    first = raw.get('first')
    last = raw.get('repair_last', 1)
    ceiling = raw.get('ceiling', MAX_LEVEL)
    limit = raw.get('step_limit', MAX_STEP)
    if not _int(size) or not _int(first) or not _int(last):
        raise BadSettings('settings need integer size, first and repair_last')
    if not _int(ceiling) or not _int(limit):
        raise BadSettings('ceiling and step_limit must be integers')
    if size < 1 or size > MAX_TICKS:
        raise ScopeExceeded('size outside 1..%d' % MAX_TICKS)
    if ceiling < 0 or limit < 0:
        raise BadSettings('negative ceiling or step_limit')
    if not 0 <= first <= MAX_LEVEL or not 0 <= last <= MAX_LEVEL:
        raise BadSettings('first and repair_last must be in 0..%d' % MAX_LEVEL)
    return {
        'size': size,
        'first': first,
        'repair_last': last,
        # The board only carries 0..3 levels and may step by at most two.
        'ceiling': min(ceiling, MAX_LEVEL),
        'step_limit': min(limit, MAX_STEP),
    }


def parse_slips(raw, size):
    if not isinstance(raw, (list, tuple)):
        raise BadSlips('slips is not a list')
    slips = []
    for ordinal, item in enumerate(raw):
        if not isinstance(item, (list, tuple)) or len(item) != 4:
            raise BadSlips('slip %d is not [lane, start, stop, printed]' % ordinal)
        lane, start, stop, printed = item
        if not isinstance(lane, str) or not lane:
            raise BadSlips('slip %d has no head name' % ordinal)
        if not _int(start) or not _int(stop) or not _int(printed):
            raise BadSlips('slip %d needs integer bounds and printed sum' % ordinal)
        if not 0 <= start < stop <= size:
            raise BadSlips('slip %d window outside the board' % ordinal)
        if printed < 0:
            raise BadSlips('slip %d has a negative printed sum' % ordinal)
        slips.append({'ordinal': ordinal, 'lane': lane, 'start': start,
                      'stop': stop, 'printed': printed})
    return slips


def _remaining(slip, pos, cur, ceiling, limit, cache):
    """Best/worst further contribution of one slip after fixing ``cur`` at ``pos``."""
    key = (slip['ordinal'], pos, cur)
    hit = cache.get(key)
    if hit is not None:
        return hit
    low = high = 0
    for tick in range(max(slip['start'], pos + 1), slip['stop']):
        step = tick - pos
        low += max(0, cur - limit * step)
        high += min(ceiling, cur + limit * step)
    cache[key] = (low, high)
    return low, high


def _search(size, ceiling, limit, first, last, low, high, slips):
    """Lexicographically first band satisfying per-slip target intervals."""
    count = len(slips)
    active_at = [[] for _ in range(size)]
    closed_at = [[] for _ in range(size)]
    opened = set()
    for pos in range(size):
        for i, slip in enumerate(slips):
            if slip['start'] == pos:
                opened.add(i)
        for i in list(opened):
            if slips[i]['stop'] <= pos:
                opened.discard(i)
        active_at[pos] = sorted(opened)
        closed_at[pos] = [i for i, slip in enumerate(slips) if slip['stop'] - 1 == pos]

    tape = []
    failed = set()
    cache = {}

    def dfs(pos, cur, acc):
        nxt = pos + 1
        if nxt == size:
            return True
        if nxt == 0:
            choices = (first,)
        elif last is not None and nxt == size - 1:
            choices = (last,)
        else:
            choices = range(ceiling + 1)
        for value in choices:
            if pos >= 0 and abs(value - cur) > limit:
                continue
            if last is not None:
                rest = size - 1 - nxt
                if abs(last - value) > limit * rest:
                    continue
            nxt_acc = list(acc)
            for i in active_at[nxt]:
                nxt_acc[i] += value
            ok = True
            for i in closed_at[nxt]:
                if not (low[i] <= nxt_acc[i] <= high[i]):
                    ok = False
                    break
            if ok:
                for i, slip in enumerate(slips):
                    if slip['stop'] - 1 <= nxt:
                        continue
                    lo_rest, hi_rest = _remaining(slip, nxt, value, ceiling, limit, cache)
                    if nxt_acc[i] + lo_rest > high[i] or nxt_acc[i] + hi_rest < low[i]:
                        ok = False
                        break
            if not ok:
                continue
            key = None
            if nxt < size - 1:
                key = (nxt, value, tuple(nxt_acc[i] for i in active_at[nxt]))
                if key in failed:
                    continue
            tape.append(value)
            if dfs(nxt, value, nxt_acc):
                return True
            tape.pop()
            if key is not None:
                failed.add(key)
        return False

    if size == 1:
        if last is not None and first != last:
            return None
        alone = first
        for i, slip in enumerate(slips):
            if not (slip['start'] <= 0 < slip['stop']):
                continue
            if not (low[i] <= alone <= high[i]):
                return None
        return [alone]
    if dfs(-1, 0, [0] * count):
        return list(tape)
    return None


def _result(decision, mode, reason='', tape=None, slips=None, residues=None, heads=None):
    return {
        'decision': decision,
        'mode': mode,
        'reason': reason,
        'tape': list(tape or []),
        'residues': residues or {},
        'slips': slips or [],
        'heads': heads or {},
    }


def solve(settings, raw_slips, mode):
    """Solve one authorization over already parsed settings and raw slips."""
    if mode not in MODES:
        return _result('unknown_mode', mode, 'mode')
    try:
        cfg = parse_settings(settings)
        slips = parse_slips(raw_slips, cfg['size'])
    except ScopeExceeded as exc:
        return _result('scope_exceeded', mode, str(exc))
    except BadSettings as exc:
        return _result('invalid_settings', mode, str(exc))
    except BadSlips as exc:
        return _result('invalid_slips', mode, str(exc))

    if len(slips) > MAX_SLIPS:
        return _result('scope_exceeded', mode, 'too many slips')
    heads = sorted({slip['lane'] for slip in slips if slip['lane'] != 'hard'})
    if len(heads) > MAX_HEADS:
        return _result('scope_exceeded', mode, 'too many adjustable heads')

    size = cfg['size']
    ceiling = cfg['ceiling']
    limit = cfg['step_limit']
    if cfg['first'] != 1:
        return _result('no_band', mode, 'first')
    last = None if mode == 'archive' else cfg['repair_last']

    tape = None
    if mode == 'archive':
        low = [slip['printed'] for slip in slips]
        high = list(low)
        tape = _search(size, ceiling, limit, cfg['first'], None, low, high, slips)
    elif mode == 'conventional':
        low = [slip['printed'] if slip['lane'] == 'hard' else slip['printed'] - 1
               for slip in slips]
        high = [slip['printed'] if slip['lane'] == 'hard' else slip['printed'] + 1
                for slip in slips]
        tape = _search(size, ceiling, limit, cfg['first'], last, low, high, slips)
    else:
        options = [{}]
        for head in heads:
            options.append({head: -1})
            options.append({head: 1})
        for comp in options:
            low = []
            high = []
            for slip in slips:
                shift = 0 if slip['lane'] == 'hard' else comp.get(slip['lane'], 0)
                low.append(slip['printed'] + shift)
                high.append(slip['printed'] + shift)
            candidate = _search(size, ceiling, limit, cfg['first'], last, low, high, slips)
            if candidate is not None and (tape is None or candidate < tape):
                tape = candidate
    if tape is None:
        return _result('no_band', mode, 'constraints')

    residues = {}
    slip_rows = []
    per_lane = {}
    for slip, level in zip(slips, _residues(tape, slips)):
        lane = slip['lane']
        residues.setdefault(lane, []).append(level)
        per_lane.setdefault(lane, []).append(level)
        row = {'ordinal': slip['ordinal'], 'lane': lane, 'start': slip['start'],
               'stop': slip['stop'], 'printed': slip['printed'], 'residue': level}
        for extra in ('source', 'version'):
            if extra in slip:
                row[extra] = slip[extra]
        slip_rows.append(row)

    heads_out = {}
    if mode == 'repair':
        for lane in heads:
            values = per_lane.get(lane, [])
            if len(set(values)) != 1 or abs(values[0]) > 1:
                return _result('no_band', mode, 'head_conflict')
            heads_out[lane] = values[0]
        if sum(1 for value in heads_out.values() if value) > 1:
            return _result('no_band', mode, 'head_conflict')
    elif mode == 'archive':
        if any(level for lane, values in residues.items() for level in values):
            return _result('no_band', mode, 'archive_conflict')
        heads_out = {lane: 0 for lane in heads}
    else:
        if any(abs(level) > 1 for values in residues.values() for level in values):
            return _result('no_band', mode, 'offset_conflict')
    if residues.get('hard') and any(residues['hard']):
        return _result('no_band', mode, 'hard_conflict')

    return _result('band_restored', mode, '', tape, slip_rows, residues, heads_out)


def _residues(tape, slips):
    return [sum(tape[slip['start']:slip['stop']]) - slip['printed'] for slip in slips]


def _collect(facts):
    """Split delivered bodies into settings and slips, preserving version order."""
    settings = None
    slips = []
    for fact in facts:
        try:
            body = json.loads(fact['body'])
        except (TypeError, ValueError):
            return None, None, 'body'
        if isinstance(body, dict) and 'size' in body and 'first' in body:
            if settings is not None:
                return None, None, 'duplicate_settings'
            settings = body
        elif isinstance(body, list) and len(body) == 4:
            slip = list(body)
            slips.append({'raw': slip, 'source': fact['ledger'], 'version': fact['version']})
        else:
            return None, None, 'body_shape'
    if settings is None or not slips:
        return None, None, 'missing'
    return settings, slips, ''


def evidence(db, consumer='reader'):
    """Re-verify the delivered batch against mirror heads on the same version.

    Only rows that match on ``uid``, ``name`` and ``version`` are trusted.  The
    body is read from that exact ledger version, its action must be a write and
    the consumer must have actually received a delivered Watch event for it.
    """
    from .store import one, rows
    heads = rows(db, "SELECT * FROM mirror_entries WHERE consumer=? AND status='visible' "
                     "ORDER BY version, name", (consumer,))
    facts = []
    for head in heads:
        ledger = rows(db, 'SELECT * FROM resource_versions WHERE uid=? AND name=? AND version=?',
                      (head['uid'], head['name'], head['version']))
        if len(ledger) != 1:
            return None, None, 'identity'
        row = ledger[0]
        if row['action'] != 'put':
            return None, None, 'action'
        delivered = one(db, "SELECT 1 AS ok FROM watch_events WHERE consumer=? AND version=? "
                            "AND resource=? AND status='delivered'",
                        (consumer, row['version'], row['id']))
        if not delivered:
            return None, None, 'delivery'
        facts.append({'name': head['name'], 'version': head['version'],
                      'ledger': row['id'], 'body': row['body']})
    settings, slips, problem = _collect(facts)
    if problem:
        return None, None, problem
    return settings, slips, ''


def cold_read(path, band):
    """Open the native database with an independent reader and read the band."""
    with closing(sqlite3.connect(str(path))) as db:
        try:
            return [row[0] for row in
                    db.execute('SELECT level FROM gauge_ticks WHERE band=? ORDER BY tick', (band,))]
        except sqlite3.OperationalError:
            return []


def write_device(path, tape):
    """Write a full band to an independent device reader; never a partial one."""
    with closing(sqlite3.connect(str(path))) as db:
        with db:
            db.execute('CREATE TABLE IF NOT EXISTS tape(tick INTEGER PRIMARY KEY, level INTEGER)')
            db.execute('DELETE FROM tape')
            if tape:
                db.executemany('INSERT INTO tape VALUES(?,?)', enumerate(tape))


def read_device(path):
    """Cold-open the device file and read the ticks back."""
    with closing(sqlite3.connect(str(path))) as db:
        try:
            return [row[0] for row in db.execute('SELECT level FROM tape ORDER BY tick')]
        except sqlite3.OperationalError:
            return []


def _band_id(x):
    return x.get('band') or x.get('id') or x.get('event_id')


def _clear_band(db, band):
    db.execute('DELETE FROM gauge_ticks WHERE band=?', (band,))
    db.execute('DELETE FROM gauge_slips WHERE band=?', (band,))
    db.execute('DELETE FROM gauge_heads WHERE band=?', (band,))
    db.execute('DELETE FROM gauge_bands WHERE id=?', (band,))


def handle(db, x):
    from .store import rows
    op = x.get('op', 'restore')
    if op not in ('restore', 'recover', 'band'):
        return {'decision': 'unknown_operation'}
    band = _band_id(x)
    mode = x.get('mode', 'repair')
    consumer = x.get('consumer', 'reader')
    device = x.get('device')
    if not band:
        return {'decision': 'invalid_request', 'tape': [], 'cold_tape': []}

    def fail(decision, reason=''):
        _clear_band(db, band)
        if device:
            write_device(device, [])
        return {'decision': decision, 'band': band, 'mode': mode, 'reason': reason,
                'tape': [], 'residues': {}, 'slips': [], 'heads': {},
                'cold_tape': read_device(device) if device else []}

    settings, packed, problem = evidence(db, consumer)
    if problem:
        return fail('evidence_' + problem, problem)

    raw = [item['raw'] for item in packed]
    extras = packed
    result = solve(settings, raw, mode)
    if result['decision'] != 'band_restored':
        return fail(result['decision'], result['reason'])

    # Attach provenance: the exact ledger version each slip came from.
    for row, extra in zip(result['slips'], extras):
        row['source'] = extra['source']
        row['version'] = extra['version']

    tape = result['tape']
    _clear_band(db, band)
    db.execute('INSERT INTO gauge_bands VALUES(?,?,?,?,?,?,?,?)',
               (band, consumer, mode, settings['size'], result['decision'],
                json.dumps(tape), json.dumps(result['residues'], sort_keys=True),
                json.dumps(result['heads'], sort_keys=True)))
    db.executemany('INSERT INTO gauge_ticks VALUES(?,?,?)',
                   [(band, tick, level) for tick, level in enumerate(tape)])
    for row in result['slips']:
        db.execute('INSERT INTO gauge_slips VALUES(?,?,?,?,?,?,?,?,?)',
                   (band, row['ordinal'], row['lane'], row['start'], row['stop'],
                    row['printed'], row['residue'], row.get('source', ''), row.get('version', 0)))
    for lane, value in result['heads'].items():
        db.execute('INSERT INTO gauge_heads VALUES(?,?,?)', (band, lane, value))

    result['band'] = band
    if device:
        write_device(device, tape)
        result['cold_tape'] = read_device(device)
    else:
        result['cold_tape'] = []
    return result


def restore(path, x):
    """Run the command and cold-read the native band back after it committed."""
    from .store import connect, run
    db = connect(path)
    try:
        result = run(db, 'gauge-restore', x)
    finally:
        db.close()
    band = result.get('band') or _band_id(x)
    result['cold_tape'] = cold_read(path, band)
    return result
