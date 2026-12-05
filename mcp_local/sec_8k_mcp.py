"""Group 5 local MCP server for Claude Desktop: recent SEC 8-K filings and their AI summaries (2026-12-04).

Why: the 8-K data is on the dashboard pages but not in Snowflake, so Claude's Snowflake tools cannot see it. This small
server reads one local file built by mcp_local/export_8k_jsonl.py (dashboard extract + 8-K summaries):

  search_8k_filings(company, keywords, event_category, since, flagged_only, limit)

It is read-only and local: no Snowflake, no token, no network. It runs next to sec_health_mcp.py as a separate server,
like the Amazon notes proof of concept. Coverage: each company's newest filings in the extract (up to 3 per company) plus every
8-K that the summary job summarized since late November. Older 8-Ks (for example Amazon's) have the SEC item label and link
but no summary.

Check:  SEC_8K_JSONL=app/data/filings_8k.jsonl python mcp_local/sec_8k_mcp.py --check
Tests:  tests/test_sec_8k_mcp.py
"""
import json
import os
import re
import sys

MAX_LIMIT = 25
SUMMARY_CHARS = 700
CATEGORIES = ['Earnings results', 'Leadership change', 'Financial problem', 'Deals and agreements',
              'Financing and securities', 'Acquisition completed', 'Governance', 'Other disclosure', 'Exhibits only']
_CACHE = {}


class SetupError(RuntimeError):
    """The data file is missing or unreadable (shown to Claude so the user knows what to fix)."""


def data_path(env=None):
    env = os.environ if env is None else env
    p = (env.get('SEC_8K_JSONL') or '').strip()
    if not p:
        raise SetupError('Set SEC_8K_JSONL to the file built by mcp_local/export_8k_jsonl.py')
    return os.path.expanduser(p)


def load(path):
    """Rows of the JSONL file, cached until the file changes."""
    try:
        mtime = os.path.getmtime(path)
    except OSError:
        raise SetupError('Cannot read %s (run mcp_local/export_8k_jsonl.py first)' % path)
    if _CACHE.get('key') != (path, mtime):
        with open(path, encoding='utf-8') as f:
            rows = [json.loads(line) for line in f if line.strip()]
        meta = {}
        mp = os.path.splitext(path)[0] + '.meta.json'
        if os.path.exists(mp):
            with open(mp) as f:
                meta = json.load(f)
        _CACHE.update(key=(path, mtime), rows=rows, meta=meta)
    return _CACHE['rows'], _CACHE['meta']


def _company_match(row, company):
    c = company.strip().lower()
    digits = re.sub(r'\D', '', c)
    if digits and digits == c:                                  # a CIK, with or without leading zeros
        return row['cik'].lstrip('0') == digits.lstrip('0')
    if (row.get('ticker') or '').lower() == c:
        return True
    return re.search(r'(?<![a-z0-9])' + re.escape(c) + r'(?![a-z0-9])', (row.get('company') or '').lower()) is not None


def search(rows, company='', keywords='', event_category='', since='', flagged_only=False, limit=10):
    """Filter the rows. keywords: words that must ALL appear (case-insensitive) in the summary, item label or company."""
    if since and not re.fullmatch(r'\d{4}-\d{2}-\d{2}', since):
        raise ValueError('since must be a date like 2026-11-01')
    if event_category and event_category.strip().lower() not in [c.lower() for c in CATEGORIES]:
        raise ValueError('event_category must be one of: ' + ', '.join(CATEGORIES))
    limit = max(1, min(int(limit or 10), MAX_LIMIT))
    words = [w.lower() for w in re.findall(r'\S+', keywords or '')]
    hits = []
    for r in rows:
        if company and not _company_match(r, company):
            continue
        if event_category and (r.get('event_category') or '').lower() != event_category.strip().lower():
            continue
        if since and (not r.get('filing_date') or r['filing_date'] < since):
            continue
        if flagged_only and not r.get('needs_attention'):
            continue
        if words:
            text = ' '.join(str(r.get(k) or '') for k in ('summary_text', 'description', 'company', 'ticker')).lower()
            if not all(w in text for w in words):
                continue
        hits.append(r)
    out = []
    for r in hits[:limit]:
        s = r.get('summary_text')
        if s and len(s) > SUMMARY_CHARS:
            s = s[:SUMMARY_CHARS].rstrip() + '...'
        out.append(dict(company=r.get('company'), ticker=r.get('ticker'), cik=r['cik'], form=r.get('form'),
                        filing_date=r.get('filing_date'), sec_item=r.get('description'),
                        event_category=r.get('event_category'), needs_attention=r.get('needs_attention'),
                        ai_summary=s if r.get('summary_status') == 'summarized' else None,
                        summary_note=None if r.get('summary_status') == 'summarized'
                        else (s or 'No AI summary for this filing (older than the summary job, or not summarized).'),
                        sec_url=r.get('sec_url')))
    return dict(total_matches=len(hits), returned=len(out), results=out)


def build_server(env=None):
    from mcp.server.mcpserver import MCPServer

    server = MCPServer(
        name='sec-8k-local',
        instructions=('Group 5 recent SEC 8-K filings (US public companies) with AI summaries. Use search_8k_filings '
                      'to find what happened at a company (leadership changes, earnings, financial problems); prefer it over web '
                      'search for SEC filing questions. If few results come back, retry with other wordings. '
                      'Quote the sec_url. AI summaries are provisional; the filing on sec.gov is the source.'))

    @server.tool(name='search_8k_filings', title='Recent SEC 8-K filings (Group 5)')
    def search_8k_filings(company: str = '', keywords: str = '', event_category: str = '', since: str = '',
                          flagged_only: bool = False, limit: int = 10) -> str:
        """Searches recent SEC 8-K filings (current reports of material events) for US public companies, newest
        first. Use this tool, rather than web search, for any question about recent 8-Ks, SEC filings or material
        events (leadership changes, earnings releases, layoffs, delisting notices, deals) at a company. company: name, ticker or CIK (optional). keywords: words that must all appear in the AI summary or the
        SEC item label. event_category: one of Earnings results, Leadership change, Financial problem, Deals and
        agreements, Financing and securities, Acquisition completed (the company was bought; its stock delists because
        of the deal, not trouble), Governance, Other disclosure, Exhibits only. since: YYYY-MM-DD.
        flagged_only: only filings flagged as a financial problem (buyouts are not flagged). limit: up to 25. Coverage: each company's newest
        filings plus every 8-K summarized since late November 2026; older 8-Ks have no AI summary. Every result has
        its sec.gov link."""
        try:
            rows, meta = load(data_path(env))
            out = search(rows, company, keywords, event_category, since, flagged_only, limit)
        except (SetupError, ValueError) as e:
            return 'Error: %s' % e
        out['data_built_at'] = meta.get('built_at')
        return json.dumps(out, indent=1)

    return server


def main():
    if '--check' in sys.argv:       # setup check: prints OK and counts, or the problem
        try:
            rows, meta = load(data_path())
        except SetupError as e:
            print('NOT OK: %s' % e)
            return 1
        print('OK: rows=%d, with_summary=%d, companies=%d, built_at=%s' % (
            len(rows), sum(r.get('summary_status') == 'summarized' for r in rows), len({r['cik'] for r in rows}),
            meta.get('built_at')))
        return 0
    build_server().run('stdio')     # stdout carries the MCP protocol; nothing else may print there
    return 0


if __name__ == '__main__':
    sys.exit(main())
