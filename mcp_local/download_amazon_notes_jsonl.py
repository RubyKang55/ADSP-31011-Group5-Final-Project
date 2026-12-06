#!/usr/bin/env python3
"""Download the already-exported Amazon SEC Notes JSONL for the local MCP.

Source: team-produced Silver Enriched SEC Notes snapshot, 70 10-K/10-Q filings,
7,280 chunks. This script ONLY READS GCS; it does not submit Dataproc jobs.

Requirements: Python 3.9+, Google Cloud CLI (`gcloud`) installed and logged in,
and `storage.objects.get` access to the source object.

Usage (from the repository root):
    python mcp_local/download_amazon_notes_jsonl.py
    python mcp_local/download_amazon_notes_jsonl.py --check-only
    python mcp_local/download_amazon_notes_jsonl.py --output /path/to/notes.jsonl
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from collections import Counter

SOURCE_URI = (
    'gs://sec-fin-lakehouse-g5-lake/'
    'poc/amazon-notes-history-20261204/part-00000'
)
AMAZON_CIK = '0001018724'
EXPECTED_CHUNKS = 7280
EXPECTED_FILINGS = 70
EXPECTED_FORMS = {'10-K': 17, '10-Q': 53}
REQUIRED = (
    'chunk_id', 'document_id', 'cik_normalized', 'accession_number',
    'form', 'filing_date', 'chunk_text', 'source_sec_filing_url',
)


def default_output() -> Path:
    return Path(__file__).resolve().parent / 'data' / 'amazon_notes_HISTORY_REAL.jsonl'


def verify(path: Path) -> dict:
    """Validate scope, identities, and source links before exposing to MCP."""
    chunks = set()
    filings = {}
    row_count = 0
    form_by_filing = {}
    with path.open('r', encoding='utf-8') as handle:
        for lineno, line in enumerate(handle, 1):
            if not line.strip():
                raise ValueError(f'blank JSONL line {lineno}')
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f'invalid JSON on line {lineno}: {exc}') from exc
            if not isinstance(row, dict):
                raise ValueError(f'line {lineno} is not an object')
            missing = [key for key in REQUIRED if key not in row]
            if missing:
                raise ValueError(f'line {lineno}: missing {missing}')
            if str(row['cik_normalized']).zfill(10) != AMAZON_CIK:
                raise ValueError(f'line {lineno}: not Amazon CIK {AMAZON_CIK}')
            form = str(row['form'])
            if form not in EXPECTED_FORMS:
                raise ValueError(f'line {lineno}: unexpected form {form!r}')
            accession = str(row['accession_number'])
            if not accession.startswith('0001018724-'):
                raise ValueError(f'line {lineno}: unexpected accession {accession!r}')
            if not isinstance(row['chunk_text'], str) or not row['chunk_text'].strip():
                raise ValueError(f'line {lineno}: missing chunk text')
            url = str(row['source_sec_filing_url'])
            if not url.startswith('https://www.sec.gov/Archives/edgar/data/1018724/'):
                raise ValueError(f'line {lineno}: invalid SEC link {url!r}')
            chunk_id = str(row['chunk_id'])
            if not chunk_id or chunk_id in chunks:
                raise ValueError(f'line {lineno}: missing or duplicate chunk_id')
            chunks.add(chunk_id)
            if accession in form_by_filing and form_by_filing[accession] != form:
                raise ValueError(f'line {lineno}: filing form conflict')
            form_by_filing[accession] = form
            filings[accession] = True
            row_count += 1
    forms = Counter(form_by_filing.values())
    if row_count != EXPECTED_CHUNKS:
        raise ValueError(f'wrong row count: {row_count} (expected {EXPECTED_CHUNKS})')
    if len(filings) != EXPECTED_FILINGS:
        raise ValueError(f'wrong filing count: {len(filings)} (expected {EXPECTED_FILINGS})')
    if dict(forms) != EXPECTED_FORMS:
        raise ValueError(f'wrong form counts: {dict(forms)} (expected {EXPECTED_FORMS})')
    return {'status': 'PASS', 'chunks': row_count, 'filings': len(filings),
            '10-K': forms['10-K'], '10-Q': forms['10-Q'], 'cik': AMAZON_CIK,
            'size_bytes': path.stat().st_size}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=default_output(),
                        help='destination JSONL (default: mcp_local/data/amazon_notes_HISTORY_REAL.jsonl)')
    parser.add_argument('--check-only', action='store_true',
                        help='validate an existing local file without network access')
    args = parser.parse_args(argv)
    output = args.output.expanduser().resolve()
    if args.check_only:
        if not output.is_file():
            parser.error(f'local file does not exist: {output}')
        print('AMAZON_NOTES_LOCAL_QA ' + json.dumps(verify(output), sort_keys=True))
        return 0
    if output.exists():
        parser.error(f'refusing to overwrite existing local file: {output}\n'
                     'Use --check-only to verify, or --output with a new path.')
    if not shutil.which('gcloud'):
        parser.error('Google Cloud CLI not found. Install gcloud or obtain the JSONL from a teammate.')
    output.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix='.amazon_notes_download_', suffix='.jsonl', dir=output.parent)
    os.close(fd)
    temp = Path(temp_name)
    try:
        print('SOURCE (GCS read-only):', SOURCE_URI, flush=True)
        print('DESTINATION:', output, flush=True)
        result = subprocess.run(['gcloud', 'storage', 'cp', SOURCE_URI, str(temp)], check=False)
        if result.returncode:
            raise RuntimeError('GCS download failed. Check `gcloud auth login`, active project, '
                               'and storage.objects.get permission. Ask a teammate to share '
                               'the JSONL privately if you do not have GCS access.')
        summary = verify(temp)
        # Atomic exclusive create: never replace even if another process produced the file.
        try:
            os.link(temp, output)
        except FileExistsError as exc:
            raise RuntimeError(f'destination appeared during download; refusing overwrite: {output}') from exc
        print('AMAZON_NOTES_LOCAL_QA ' + json.dumps(summary, sort_keys=True))
        print('DOWNLOAD_COMPLETE', output)
        print('Set SEC_NOTES_JSONL to this absolute path in Claude Desktop config.')
        return 0
    finally:
        temp.unlink(missing_ok=True)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (OSError, RuntimeError, ValueError) as exc:
        print(f'ERROR: {exc}', file=sys.stderr)
        sys.exit(1)
