#!/usr/bin/env python3
"""Run year-scoped FSDS Silver batches from the repository root.

Examples:
  python code/silver_run_fsds.py --year 2025             # read-only preflight
  python code/silver_run_fsds.py --year 2025 --write-silver
  python code/silver_run_fsds.py --all --write-silver     # 18 Dataproc jobs; billed

No deletion or overwrite. A partially written year stops execution for manual review.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

TABLES = ('filing', 'fact_reported', 'fact_missing_values',
          'fact_invalid_dates', 'fact_unmatched_filings', 'fact_segmented')


def gcloud(*arguments):
    return subprocess.run(['gcloud', *arguments], capture_output=True, text=True)


def scope_of(year):
    qs = [f'{year}q{q}' for q in range(1, 4 if year == 2026 else 5)]
    return '__'.join(qs)


def inspect_delta(path):
    log = path + '/_delta_log/00000000000000000000.json'
    proc = gcloud('storage', 'cat', log)
    if proc.returncode != 0:
        return None
    rows = 0
    metadata = []
    file_count = 0
    for line in proc.stdout.splitlines():
        if not line.strip():
            continue
        entry = json.loads(line)
        if 'metaData' in entry:
            metadata.append(json.loads(entry['metaData']['schemaString']))
        if 'add' in entry:
            file_count += 1
            stats = json.loads(entry['add'].get('stats') or '{}')
            if 'numRecords' not in stats:
                raise RuntimeError(f'{path}: Delta add action lacks numRecords')
            rows += int(stats['numRecords'])
    if len(metadata) != 1:
        raise RuntimeError(f'{path}: no valid version-zero Delta snapshot')
    return {'rows': rows, 'schema': metadata[0], 'files': file_count}


def scope_status(base, scope):
    root = base + '/' + scope
    directory = gcloud('storage', 'ls', root + '/')
    if directory.returncode != 0 or not directory.stdout.strip():
        # Distinguish no folder from an authentication/permission error.
        msg = directory.stderr.lower()
        if any(s in msg for s in ('matched no objects', 'not found', 'does not exist')):
            return 'absent', {}
        if directory.returncode != 0:
            raise RuntimeError('Cannot list ' + root + ': ' + directory.stderr.strip())
        return 'absent', {}
    found = {}
    for name in TABLES:
        table = inspect_delta(root + '/' + name)
        if table is None:
            raise RuntimeError(f'PARTIAL SCOPE {scope}: missing committed Delta for {name}; no overwrite')
        found[name] = table
    if found['filing']['rows'] <= 0 or found['fact_reported']['rows'] <= 0:
        raise RuntimeError(f'Unexpected zero core rows in {scope}')
    return 'complete', found


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument('--year', type=int, choices=range(2009, 2027))
    target.add_argument('--all', action='store_true')
    parser.add_argument('--write-silver', action='store_true')
    a = parser.parse_args()
    script = Path('code/silver_01_build_fsds.py')
    submit = Path('code/submit_batch.sh')
    if not script.exists() or not submit.exists():
        parser.error('Run in repository root after placing scripts under code/')
    bucket = os.environ.get('BUCKET', 'sec-fin-lakehouse-g5-lake')
    base = f'gs://{bucket}/lakehouse/silver/fsds'
    years = list(range(2009, 2027)) if a.all else [a.year]
    baseline_schema = None
    for year in years:
        scope = scope_of(year)
        print(f'\n====== {year}: {scope} ======', flush=True)
        status, found = scope_status(base, scope)
        if status == 'complete':
            print('SKIP: committed scope already present', flush=True)
        else:
            args = ['bash', str(submit), script.name, f'--year={year}']
            if a.write_silver:
                args.append('--write-silver')
            print('SUBMIT:', ' '.join(args), flush=True)
            subprocess.run(args, check=True)
            if not a.write_silver:
                continue
            status, found = scope_status(base, scope)
            if status != 'complete':
                raise RuntimeError(f'Year {year} finished without all committed tables')
            print('POSTWRITE SNAPSHOTS VERIFIED', flush=True)
        for name in TABLES:
            print(f'  {name}: {found[name]["rows"]:,} rows, {found[name]["files"]} files', flush=True)
        # Same normalized schema should be produced for every source-year scope.
        if baseline_schema is None:
            baseline_schema = {name: found[name]['schema'] for name in TABLES}
        else:
            for name in TABLES:
                if found[name]['schema'] != baseline_schema[name]:
                    raise RuntimeError(f'{scope}/{name}: schema inconsistent across years')
    print('\nFSDS YEAR RUNNER COMPLETE', flush=True)


if __name__ == '__main__':
    try:
        main()
    except (RuntimeError, subprocess.CalledProcessError, ValueError) as err:
        print('STOP:', err, file=sys.stderr)
        sys.exit(1)
