"""Deterministic pairwise-coverage suite selection for four simulated axes.

Pure functions only (no I/O): a profile is a four-bit string of simulated
relay states. A legal suite must cover every 00/01/10/11 projection of every
axis pair. The origin anchor owns slot zero, remaining runs are ordered by
code, and the lexicographically first legal ordered plan wins. Only profiles
carrying a real execution receipt may be selected -- a missing combination is
never fabricated.
"""
from itertools import combinations

AXIS_COUNT = 4
AXIS_PAIRS = tuple(combinations(range(AXIS_COUNT), 2))
REQUIRED = frozenset(
    (left, right, a + b)
    for left, right in AXIS_PAIRS
    for a in '01' for b in '01'
)


def pairs(profile):
    """Pairwise projection cells covered by one executed profile."""
    return frozenset(
        (left, right, profile[left] + profile[right])
        for left, right in AXIS_PAIRS
    )


def coverage(plan):
    covered = set()
    for profile in plan:
        covered.update(pairs(profile))
    return frozenset(covered)


def missing(plan):
    return sorted(REQUIRED - coverage(plan))


def hamming(left, right):
    return sum(a != b for a, b in zip(left, right))


def greedy(facts, anchor):
    """Prescribed heuristic build plus reverse redundancy pruning.

    Lock the anchor first, then repeatedly take the profile adding the most
    new pairwise cells; ties prefer the profile differing from the anchor on
    the most axes, then the smallest code. Once coverage is complete, walk the
    selections backwards and drop any profile whose removal keeps the suite
    complete, so no single remaining run is redundant.
    """
    if anchor not in facts:
        raise KeyError(anchor)
    covered = set(pairs(anchor))
    selected = [anchor]
    remaining = set(facts) - {anchor}
    while covered != REQUIRED:
        choice = min(
            remaining,
            key=lambda row: (-len(pairs(row) - covered),
                             -hamming(row, anchor), row),
        )
        selected.append(choice)
        remaining.discard(choice)
        covered.update(pairs(choice))
    for row in selected[:0:-1]:
        candidate = [profile for profile in selected if profile != row]
        if coverage(candidate) == REQUIRED:
            selected = candidate
    return selected


def interlock_violations(plan, anchor):
    """Profiles after the full-load origin closing more than one relay.

    The anchor (slot zero) is the approved full-load reference and is exempt;
    every later run may enable at most one simulated relay.
    """
    return [profile for profile in plan[1:] if profile.count('1') > 1]


def solve(facts, anchor, slots, interlock=False):
    """Exact search for the canonical legal suite.

    Selects only profiles present in ``facts`` (real execution receipts).
    Returns the lexicographically first ordered plan of minimum size that fits
    ``slots`` and satisfies full pairwise coverage (and the single-relay
    interlock when requested), or ``None`` when no legal suite exists -- for
    example a narrow rack or receipts missing the needed combinations.
    """
    if slots < 1 or anchor not in facts:
        return None
    pool = sorted(profile for profile in facts if profile != anchor)
    if interlock:
        pool = [profile for profile in pool if profile.count('1') <= 1]
    if pairs(anchor) == REQUIRED:
        return [anchor]
    for size in range(1, slots):
        for chosen in combinations(pool, size):
            plan = [anchor, *chosen]
            if coverage(plan) == REQUIRED:
                return plan
    return None


def decide(facts, anchor, plan, slots, interlock=False):
    """Validate a planned suite against source, authorization and rack rules.

    Decision order mirrors the physical acceptance rack: a profile without a
    trusted receipt is stale before anything else; the anchor must occupy slot
    zero; the relay interlock is physical; then coverage/uniqueness; finally
    the slot limit. Any rejection leaves the cold rack empty.
    """
    stale = sorted(set(plan) - set(facts))
    if stale:
        return 'stale_profile'
    if not plan or plan[0] != anchor or anchor not in facts:
        return 'invalid_anchor'
    if interlock and interlock_violations(plan, anchor):
        return 'relay_interlock'
    if missing(plan) or len(plan) != len(set(plan)):
        return 'invalid_coverage'
    if len(plan) > slots:
        return 'suite_slots_exhausted'
    return 'suite_written'
