"""Replay delivered native Watch observations and check an offered common causal prefix."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from .observation_prefix import (audit, conflicts, event, native, prefix_allowed,
                                 primary_grouping, publications, publish, semantic_prefix,
                                 strict_prefix)

__all__ = ['audit', 'conflicts', 'event', 'native', 'prefix_allowed', 'primary_grouping',
           'publications', 'publish', 'semantic_prefix', 'strict_prefix', 'main']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('fixture', type=Path)
    fixture = json.loads(parser.parse_args().fixture.read_text(encoding='utf-8-sig'))
    with TemporaryDirectory() as directory:
        results = audit(fixture, Path(directory))
    if 'watchable' in fixture:
        assert [row['ident'] for row in results['semantic']['cold']['catalog']] == fixture['watchable']
    if 'revised_watchable' in fixture:
        assert [row['ident'] for row in results['changed']['cold']['catalog']] == fixture['revised_watchable']
    print(json.dumps(results, sort_keys=True))


if __name__ == '__main__':
    main()
