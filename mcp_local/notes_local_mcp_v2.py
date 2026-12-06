#!/usr/bin/env python3
"""Amazon-only SEC Notes local MCP; no cloud credentials, uploads or writes.

Source: exported history JSONL of 10-K/10-Q *Notes*, NOT entire filings.
Retrieval: local lexical BM25-style ranking; NOT embeddings or semantic search.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import date
import json
import math
import os
from pathlib import Path
import re
import sys

CIK = '0001018724'
REQUIRED = ('chunk_id', 'document_id', 'cik_normalized', 'accession_number',
            'form', 'filing_date', 'tag', 'chunk_text', 'source_sec_filing_url')
TOKEN = re.compile(r"[a-z0-9]+(?:[-'][a-z0-9]+)*", re.I)
# These extremely frequent words generally add no retrieval value.
STOP = set('a an the and or for of in at by from with to on as is are was were be been this that these those it its their our we what how which does did do about regarding explain describe tell me show discuss amazon company notes disclosure disclosures latest recent'.split())


def terms(s):
    return [w for w in TOKEN.findall(str(s).casefold()) if w not in STOP and len(w) > 1]


def read_rows(path):
    rows = []
    with Path(path).expanduser().open(encoding='utf-8') as handle:
        for i, line in enumerate(handle, 1):
            if not line.strip():
                continue
            row = json.loads(line)
            missing = [x for x in REQUIRED if x not in row]
            if missing:
                raise ValueError(f'line {i}: missing {missing}')
            if str(row['cik_normalized']).zfill(10) != CIK:
                raise ValueError(f'line {i}: unexpected company CIK')
            if row['form'] not in ('10-K', '10-Q'):
                raise ValueError(f'line {i}: invalid form')
            if not isinstance(row['chunk_text'], str) or not row['chunk_text'].strip():
                raise ValueError(f'line {i}: empty chunk_text')
            try:
                date.fromisoformat(str(row['filing_date'])[:10])
            except ValueError as exc:
                raise ValueError(f'line {i}: invalid filing_date') from exc
            if not str(row['source_sec_filing_url']).startswith('https://www.sec.gov/Archives/edgar/data/1018724/'):
                raise ValueError(f'line {i}: invalid SEC source')
            rows.append(row)
    if not rows:
        raise ValueError('No rows in JSONL')
    return rows


class NotesIndex:
    def __init__(self, rows):
        self.rows = list(rows)
        self.tfs = []
        self.lengths = []
        self.df = Counter()
        self.postings = defaultdict(set)
        for i, r in enumerate(self.rows):
            # Title/taxonomy tag is useful but original text drives the ranking.
            text_words = terms(r['chunk_text'])
            title_words = terms(r.get('tag') or '')
            tf = Counter(text_words)
            tf.update({t: tf[t] + 2 for t in set(title_words)})
            self.tfs.append(tf)
            self.lengths.append(max(1, sum(tf.values())))
            for t in tf:
                self.df[t] += 1
                self.postings[t].add(i)
        self.avg_len = sum(self.lengths) / len(self.lengths)

    def search(self, query, limit=5, form=None, year=None, start_date=None,
               end_date=None, sort='relevance', cik=CIK):
        if str(cik).zfill(10) != CIK:
            raise ValueError('This MCP only contains Amazon CIK 0001018724.')
        if not isinstance(query, str) or not query.strip():
            raise ValueError('Provide a nonempty question or search terms.')
        if not 1 <= int(limit) <= 10:
            raise ValueError('limit must be 1–10.')
        if form not in (None, '', '10-K', '10-Q'):
            raise ValueError('form must be 10-K, 10-Q, or omitted.')
        if sort not in ('relevance', 'newest'):
            raise ValueError('sort must be relevance or newest.')
        if year not in (None, ''):
            year = int(year)
            if not 2000 <= year <= 2100:
                raise ValueError('year outside expected range.')
        for v in [start_date, end_date]:
            if v:
                date.fromisoformat(str(v))
        if start_date and end_date and start_date > end_date:
            raise ValueError('start_date is after end_date.')
        tokens = list(dict.fromkeys(terms(query)))
        if not tokens:
            raise ValueError('Search terms contain only common words. Try a specific topic like lease obligations.')
        # Union of indexed token matches. No false claim of conceptual/semantic matching.
        candidates = set()
        for t in tokens:
            candidates.update(self.postings.get(t, set()))
        scored = []
        N = len(self.rows)
        for i in candidates:
            row = self.rows[i]
            filing_date = str(row['filing_date'])[:10]
            if form and row['form'] != form:
                continue
            if year and int(filing_date[:4]) != year:
                continue
            if start_date and filing_date < start_date:
                continue
            if end_date and filing_date > end_date:
                continue
            tf = self.tfs[i]
            matched = [t for t in tokens if tf.get(t)]
            if not matched:
                continue
            k1, b = 1.4, 0.75
            score = 0.0
            for t in matched:
                freq = tf[t]
                idf = math.log(1 + (N - self.df[t] + 0.5) / (self.df[t] + 0.5))
                score += idf * (freq * (k1 + 1)) / (freq + k1 * (1 - b + b * self.lengths[i] / self.avg_len))
            # Prefer more of the user's distinct terms, but never require all terms.
            score *= (len(matched) / len(tokens)) ** 1.6
            scored.append((score, filing_date, str(row['chunk_id']), i, matched))
        if sort == 'newest':
            scored.sort(key=lambda x: (-int(x[1].replace('-', '')), -x[0], x[2]))
        else:
            scored.sort(key=lambda x: (-x[0], -int(x[1].replace('-', '')), x[2]))
        hits = []
        for score, filing_date, chunk_id, i, matched in scored[:int(limit)]:
            r = self.rows[i]
            content = r['chunk_text']
            hits.append({
                'chunk_id': chunk_id,
                'document_id': str(r['document_id']),
                'accession_number': str(r['accession_number']),
                'form': r['form'],
                'filing_date': filing_date,
                'tag': str(r.get('tag') or ''),
                'chunk_index': r.get('chunk_index'),
                'excerpt': content[:1800],
                'excerpt_truncated': len(content) > 1800,
                'source_sec_filing_url': r['source_sec_filing_url'],
                'matched_terms': matched,
                'lexical_score': round(score, 3),
            })
        return {
            'query': {'text': query, 'cik': CIK, 'form': form, 'year': year,
                      'start_date': start_date, 'end_date': end_date, 'sort': sort},
            'matching_chunks': len(scored), 'matches_returned': len(hits),
            'hits': hits,
            'coverage': 'Amazon 10-K and 10-Q Notes only, from the supplied local snapshot; not entire SEC filings or live data.',
            'retrieval_method': 'local lexical BM25-style token ranking; no embeddings',
            'caution': 'Excerpts are evidence, not generated answers. Cite the specific SEC filing URL and date. No results does not prove absence from filings.',
        }


def get_index():
    path = os.environ.get('SEC_NOTES_JSONL')
    if not path:
        raise ValueError('Set SEC_NOTES_JSONL to the local amazon_notes_HISTORY_REAL.jsonl')
    return NotesIndex(read_rows(path))


def build_server(index):
    # Match the MCP SDK interface already tested with the original one-company MCP.
    from mcp.server.mcpserver import MCPServer
    server = MCPServer(name='amazon-notes-history', instructions=(
        'Search 70 Amazon 10-K/10-Q Notes filings from local JSONL. '
        'Call search_sec_notes with topic keywords, optionally a year/form. '
        'It is lexical retrieval, not semantic search. Do not invent facts. '
        'For latest annual use form=10-K and sort=newest; for latest quarter use form=10-Q. '
        'Cite SEC URL + filing_date; avoid implying these excerpts cover complete filings.'))

    @server.tool(name='search_sec_notes', title='Search Amazon SEC Notes history')
    def search_sec_notes(keywords: str, cik: str = CIK, limit: int = 5,
                         form: str = '', year: int = 0,
                         start_date: str = '', end_date: str = '',
                         sort: str = 'relevance') -> str:
        """Search Amazon Notes with lexical ranking. Filter filing year/form/date; return dated SEC citations."""
        try:
            result = index.search(keywords, cik=cik, limit=limit, form=form or None,
                                  year=year or None, start_date=start_date or None,
                                  end_date=end_date or None, sort=sort)
            return json.dumps(result, ensure_ascii=False)
        except (ValueError, TypeError) as exc:
            return json.dumps({'error': str(exc)}, ensure_ascii=False)
    return server


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--check', action='store_true')
    p.add_argument('--search', help='Local direct search test; no MCP client required')
    p.add_argument('--form', choices=['10-K','10-Q'])
    p.add_argument('--year', type=int)
    p.add_argument('--sort', choices=['relevance','newest'], default='relevance')
    p.add_argument('--limit', type=int, default=5)
    args = p.parse_args()
    try:
        index = get_index()
        if args.check:
            filings = set(r['accession_number'] for r in index.rows)
            forms = Counter(r['form'] for r in index.rows)
            print('OK: rows=%d, filings=%d, CIK=%s, forms=%s' %
                  (len(index.rows), len(filings), CIK, dict(forms)))
            return 0
        if args.search is not None:
            print(json.dumps(index.search(args.search, limit=args.limit,
                    form=args.form, year=args.year, sort=args.sort),
                    ensure_ascii=False, indent=2))
            return 0
        build_server(index).run('stdio')
        return 0
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print('NOT OK: '+str(exc), file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
