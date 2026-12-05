"""Build the local 8-K file for the Claude demo (2026-12-04). Read-only: reads local Parquet, writes one JSONL.

Inputs (both already on the laptop, nothing is read from or written to GCS here):
  app/data/app_v1/            the dashboard extract (gcloud storage cp -r gs://<bucket>/lakehouse/serving/app_v1 app/data/)
                              recent_filings: each company's 3 newest 10-K / 10-Q / 8-K filings, with the SEC item label,
                              event category, needs-attention flag and sec.gov link; companies: name and ticker
  app/data/summaries.parquet  the AI summaries of 8-Ks (gcloud storage cp
                              gs://<bucket>/lakehouse/silver_enriched/recent_filing_summary/summaries.parquet app/data/)
Output:
  app/data/filings_8k.jsonl   one 8-K (or 8-K/A) per line, plus filings_8k.meta.json (counts and build time)
  Both are under app/data/, which is git-ignored.

Run (needs pandas + pyarrow, e.g. the dashboard venv):  python mcp_local/export_8k_jsonl.py
"""
import argparse
import datetime as dt
import json
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KEEP = ['cik', 'company', 'ticker', 'accession_number', 'form', 'filing_date', 'description', 'event_category',
        'needs_attention', 'summary_status', 'summary_text', 'sec_url']


def sec_index_url(cik, accession):
    """sec.gov filing index page, built from CIK + accession (used when the extract has no link)."""
    return 'https://www.sec.gov/Archives/edgar/data/%d/%s/%s-index.htm' % (
        int(cik), accession.replace('-', ''), accession)


def is_completed_deal(description):
    """An 8-K that reports a delisting (Item 3.01) together with a completed acquisition (Item 2.01) or a change in
    control (Item 5.01) is a buyout: the stock stops trading because the buyer owns it, not because the company broke
    a listing rule. The dashboard's rule flags these as 'Financial problem'; here they become 'Acquisition completed'.
    Checked 2026-12-04: 2,313 of 3,986 'Financial problem' 8-Ks match, and all 18 of those with an AI summary
    describe a completed merger or acquisition.
    Same rule as code/silver_recent_filing_enriched.py (2026-12-04): it stays a problem when the filing also lists
    Item 1.03 (bankruptcy), 1.05 (cybersecurity incident) or 4.02 (financial statements can't be relied on)."""
    d = description or ''
    if any('Item %s' % i in d for i in ('1.03', '1.05', '4.02')):
        return False
    return 'Item 3.01' in d and ('Item 2.01' in d or 'Item 5.01' in d)


def _clean(v):
    if v is None:
        return None
    try:
        if v != v:          # NaN / NaT
            return None
    except Exception:       # noqa: BLE001 - arrays and other odd values: keep as is
        pass
    if hasattr(v, 'isoformat'):
        return v.isoformat()[:10]
    return v


def build_rows(filings, summaries, names):
    """filings, summaries: lists of dicts (extract recent_filings rows, summary rows); names: cik -> (name, ticker).
    Returns one dict per 8-K: the extract's 8-Ks with the newest summary joined on (cik, accession_number), plus
    summarized 8-Ks that fell out of the extract's 3-per-company window (form, date and category unknown there)."""
    summ = {}
    for s in summaries:
        k = (str(s['cik']).zfill(10), s['accession_number'])
        if k not in summ or str(s.get('summary_created_at') or '') > str(summ[k].get('summary_created_at') or ''):
            summ[k] = s
    out, seen = [], set()
    for f in filings:
        if not str(f.get('form') or '').startswith('8-K'):
            continue
        cik = str(f['cik']).zfill(10)
        k = (cik, f['accession_number'])
        seen.add(k)
        s = summ.get(k, {})
        name, ticker = names.get(cik, (None, None))
        desc, cat, flag = _clean(f.get('description')), _clean(f.get('event_category')), bool(f.get('needs_attention'))
        if is_completed_deal(desc):
            cat, flag = 'Acquisition completed', False
        out.append(dict(cik=cik, company=name, ticker=ticker, accession_number=f['accession_number'], form=f['form'],
                        filing_date=str(_clean(f.get('filing_date')) or '')[:10] or None,
                        description=desc, event_category=cat, needs_attention=flag,
                        summary_status=_clean(s.get('summary_status') or f.get('summary_status')),
                        summary_text=_clean(s.get('summary_text') or f.get('summary_text')),
                        sec_url=_clean(f.get('filing_link')) or sec_index_url(cik, f['accession_number'])))
    for k, s in summ.items():
        if k in seen:
            continue
        name, ticker = names.get(k[0], (None, None))
        out.append(dict(cik=k[0], company=name, ticker=ticker, accession_number=k[1], form='8-K', filing_date=None,
                        description=None, event_category=None, needs_attention=False,
                        summary_status=_clean(s.get('summary_status')), summary_text=_clean(s.get('summary_text')),
                        sec_url=sec_index_url(k[0], k[1])))
    out.sort(key=lambda r: (r['filing_date'] or '', r['accession_number']), reverse=True)
    return [{c: r.get(c) for c in KEEP} for r in out]


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--extract', default=os.path.join(ROOT, 'app', 'data', 'app_v1'))
    p.add_argument('--summaries', default=os.path.join(ROOT, 'app', 'data', 'summaries.parquet'))
    p.add_argument('--out', default=os.path.join(ROOT, 'app', 'data', 'filings_8k.jsonl'))
    a = p.parse_args(argv)
    import pandas as pd
    filings = pd.read_parquet(os.path.join(a.extract, 'recent_filings')).to_dict('records')
    comp = pd.read_parquet(os.path.join(a.extract, 'companies'), columns=['cik', 'display_name', 'ticker'])
    names = {str(r.cik).zfill(10): (_clean(r.display_name), _clean(r.ticker)) for r in comp.itertuples()}
    summaries = pd.read_parquet(a.summaries).to_dict('records') if os.path.exists(a.summaries) else []
    rows = build_rows(filings, summaries, names)
    tmp = a.out + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + '\n')
    os.replace(tmp, a.out)
    dates = [r['filing_date'] for r in rows if r['filing_date']]
    meta = dict(built_at=dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'), rows=len(rows),
                with_summary=sum(r['summary_status'] == 'summarized' for r in rows),
                companies=len({r['cik'] for r in rows}), newest_filing=max(dates) if dates else None,
                relabeled_completed_deals=sum(r['event_category'] == 'Acquisition completed' for r in rows),
                sources=['dashboard extract app_v1/recent_filings', 'silver_enriched/recent_filing_summary'])
    with open(os.path.splitext(a.out)[0] + '.meta.json', 'w') as f:
        json.dump(meta, f, indent=1)
    print('OK: wrote %s  %s' % (a.out, json.dumps(meta)))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
