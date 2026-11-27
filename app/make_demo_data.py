"""Write a SAMPLE dataset (fictional companies) in exactly the schema of code/serving_01_app_extract.py, so the dashboard
can be designed and reviewed before the real Gold/Platinum tables exist. Nothing here is real SEC data: company names
and CIKs (99xxxxxxxx) are invented, and filing links are left empty. The app shows a "Sample data" banner whenever it
reads this folder (marker file _DEMO).

Run:  python app/make_demo_data.py          -> app/data/demo/
The scoring below mirrors platinum_01_financial_health.py (same ratios, directions, pillars, peer rule and bands) in
pandas, so the sample looks like the real output; the real numbers always come from the Spark job.
"""
import os
import shutil

import numpy as np
import pandas as pd

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'data', 'demo')
RNG = np.random.default_rng(20261120)
MIN_PEERS = 8
FIRST_YEAR, LAST = 2019, (2026, 3)

INDUSTRIES = [  # sic, description, major group, major group name, division, division name, n companies
    ('7372', 'SERVICES-PREPACKAGED SOFTWARE', '73', 'Business Services', 'I', 'Services', 18),
    ('7370', 'SERVICES-COMPUTER PROGRAMMING, DATA PROCESSING, ETC.', '73', 'Business Services', 'I', 'Services', 10),
    ('2834', 'PHARMACEUTICAL PREPARATIONS', '28', 'Chemicals and Allied Products', 'D', 'Manufacturing', 16),
    ('2836', 'BIOLOGICAL PRODUCTS, (NO DIAGNOSTIC SUBSTANCES)', '28', 'Chemicals and Allied Products', 'D',
     'Manufacturing', 8),
    ('5331', 'RETAIL-VARIETY STORES', '53', 'General Merchandise Stores', 'G', 'Retail Trade', 8),
    ('5961', 'RETAIL-CATALOG & MAIL-ORDER HOUSES', '59', 'Miscellaneous Retail', 'G', 'Retail Trade', 6),
]
FIRST = ['North', 'Blue', 'Silver', 'Harbor', 'Granite', 'Cedar', 'Summit', 'River', 'Pioneer', 'Lumen', 'Atlas',
         'Beacon', 'Crescent', 'Evergreen', 'Falcon', 'Juniper', 'Keystone', 'Meridian', 'Orchid', 'Prairie', 'Quartz',
         'Redwood', 'Sterling', 'Tidal', 'Vista', 'Willow', 'Aurora', 'Bramble', 'Copper', 'Dune']
SECOND = {'73': ['Software', 'Analytics', 'Cloud', 'Data Systems', 'Logic', 'Networks'],
          '28': ['Therapeutics', 'Biosciences', 'Pharma', 'Genomics', 'Biologics', 'Labs'],
          '53': ['Stores', 'Retail', 'Outlets', 'Mercantile'], '59': ['Direct', 'Commerce', 'Brands', 'Market']}
PROFILE = {'73': dict(rev=(150, 1.0), margin=0.12, grow=0.035, lev=0.45, capex=0.04),
           '28': dict(rev=(90, 1.3), margin=-0.05, grow=0.02, lev=0.40, capex=0.05),
           '53': dict(rev=(900, 0.8), margin=0.04, grow=0.01, lev=0.65, capex=0.03),
           '59': dict(rev=(250, 0.8), margin=0.02, grow=0.015, lev=0.60, capex=0.02)}
RATIOS = [('net_margin', 'profitability', 'higher'), ('operating_margin', 'profitability', 'higher'),
          ('roa', 'profitability', 'higher'), ('roe', None, 'higher'), ('ocf_margin', 'cash_generation', 'higher'),
          ('fcf_margin', 'cash_generation', 'higher'), ('revenue_growth_yoy', 'growth', 'higher'),
          ('liabilities_to_assets', 'solvency', 'lower'), ('ocf_to_liabilities', 'solvency', 'higher'),
          ('accruals_ratio', 'earnings_quality', 'lower'), ('equity_to_assets', None, 'higher')]
PILLARS = ['profitability', 'cash_generation', 'growth', 'solvency', 'earnings_quality']
PILLAR_LABELS = {'profitability': 'Profitability', 'cash_generation': 'Cash generation', 'growth': 'Growth',
                 'solvency': 'Solvency', 'earnings_quality': 'Earnings quality'}
EVENTS = [('8-K: Item 2.02: Results of Operations and Financial Condition', 'Earnings results'),
          ('8-K: Item 5.02: Departure of Directors or Certain Officers', 'Leadership change'),
          ('8-K: Item 1.01: Entry into a Material Definitive Agreement', 'Deals and agreements'),
          ('8-K: Item 8.01: Other Events', 'Other disclosure'),
          ('8-K: Item 2.06: Material Impairments', 'Financial problem')]


def quarters():
    out = []
    for y in range(FIRST_YEAR, LAST[0] + 1):
        for q in range(1, 5):
            if (y, q) <= LAST:
                out.append((y, q))
    return out


def make_companies():
    rows, used, n = [], set(), 0
    for sic, desc, mg, mgn, dv, dvn, k in INDUSTRIES:
        for _ in range(k):
            n += 1
            while True:
                name = '%s %s' % (RNG.choice(FIRST), RNG.choice(SECOND[mg]))
                if name not in used:
                    used.add(name)
                    break
            ticker = ''.join(w[0] for w in name.split()) + RNG.choice(list('XYZQ')) if RNG.random() < 0.6 else None
            rows.append(dict(cik='99%08d' % n, display_name=name + (' Inc.' if RNG.random() < 0.6 else ' Corp.'),
                             ticker=ticker, sic_code=sic, sic_description=desc, sic_major_group=mg,
                             sic_major_group_name=mgn, sic_division=dv, sic_division_name=dvn,
                             fiscal_year_end_mmdd='1231'))
    return pd.DataFrame(rows)


def make_financials(comp):
    rows = []
    qs = quarters()
    for c in comp.itertuples():
        p = PROFILE[c.sic_major_group]
        rev = RNG.lognormal(np.log(p['rev'][0]), p['rev'][1]) * 1e6
        margin = p['margin'] + RNG.normal(0, 0.06)
        grow = p['grow'] + RNG.normal(0, 0.02)
        lev = min(0.95, max(0.15, p['lev'] + RNG.normal(0, 0.12)))
        assets = rev * RNG.uniform(2.0, 4.5)
        turn = RNG.normal(0, 0.004)          # slow drift of margin: some companies improve, some decline
        start = RNG.integers(0, 8)           # companies enter the sample at different times
        for i, (y, q) in enumerate(qs):
            if i < start:
                continue
            rev *= (1 + grow + RNG.normal(0, 0.03))
            margin = margin + turn + RNG.normal(0, 0.008)
            ni = rev * margin
            oi = rev * (margin + 0.03)
            ocf = ni + rev * RNG.normal(0.04, 0.03)
            capex = rev * max(0.0, p['capex'] + RNG.normal(0, 0.01))
            assets *= (1 + grow * 0.6 + RNG.normal(0, 0.01))
            lev = min(0.97, max(0.1, lev - turn * 2 + RNG.normal(0, 0.01)))
            liab = assets * lev
            pe = pd.Timestamp(y, 3 * q, 1) + pd.offsets.MonthEnd(0)
            withheld = RNG.random() < 0.03   # a few review rows, like Silver
            rows.append(dict(cik=c.cik, fiscal_year=y, fiscal_quarter=q, fiscal_label='FY%d Q%d' % (y, q),
                             fiscal_period_index=y * 4 + q - 1, period_end_date=pe.date(), cal_index=y * 4 + q - 1,
                             cal_label='CY%d Q%d' % (y, q), revenue=rev, operating_income=oi,
                             net_income=None if withheld else ni, operating_cash_flow=ocf,
                             capital_expenditures=capex, total_assets=assets, total_liabilities=liab,
                             stockholders_equity=assets - liab, metrics_reported=7 if withheld else 8,
                             metrics_ytd_derived=int(q == 4 and RNG.random() < 0.5),
                             latest_source_accession='99%08d-%02d-%06d' % (int(c.cik[2:]), y % 100, i)))
    f = pd.DataFrame(rows).sort_values(['cik', 'fiscal_period_index'])
    g = f.groupby('cik', group_keys=False)
    for m in ['revenue', 'operating_income', 'net_income', 'operating_cash_flow', 'capital_expenditures']:
        f[m + '_ttm'] = g[m].transform(lambda s: s.rolling(4, min_periods=4).sum())
        f.loc[g[m].transform(lambda s: s.isna().astype(int).rolling(4, min_periods=1).sum()) > 0, m + '_ttm'] = np.nan
    f['free_cash_flow_ttm'] = f['operating_cash_flow_ttm'] - f['capital_expenditures_ttm'].abs()
    ya = lambda col: g[col].shift(4)
    rev = f['revenue_ttm'].where(f['revenue_ttm'] > 0)
    avg_ta = np.where(ya('total_assets') > 0, (f['total_assets'] + ya('total_assets')) / 2, f['total_assets'])
    eq, eq_ya = f['stockholders_equity'], ya('stockholders_equity')
    avg_eq = np.where((eq > 0) & (eq_ya > 0), (eq + eq_ya) / 2, np.where(eq > 0, eq, np.nan))
    f['net_margin'] = f['net_income_ttm'] / rev
    f['operating_margin'] = f['operating_income_ttm'] / rev
    f['roa'] = f['net_income_ttm'] / avg_ta
    f['roe'] = f['net_income_ttm'] / avg_eq
    f['ocf_margin'] = f['operating_cash_flow_ttm'] / rev
    f['fcf_margin'] = f['free_cash_flow_ttm'] / rev
    f['revenue_growth_yoy'] = f['revenue_ttm'] / ya('revenue_ttm').where(ya('revenue_ttm') > 0) - 1
    f['liabilities_to_assets'] = f['total_liabilities'] / f['total_assets']
    f['ocf_to_liabilities'] = f['operating_cash_flow_ttm'] / f['total_liabilities']
    f['accruals_ratio'] = (f['net_income_ttm'] - f['operating_cash_flow_ttm']) / avg_ta
    f['equity_to_assets'] = f['stockholders_equity'] / f['total_assets']
    return f


def make_health(fin, comp):
    h = fin.merge(comp[['cik', 'sic_major_group', 'sic_major_group_name', 'sic_division', 'sic_division_name']],
                  on='cik')
    names = [r[0] for r in RATIOS]
    h['_has'] = h[names].notna().any(axis=1)
    n2 = h[h._has].groupby(['sic_major_group', 'cal_index']).cik.nunique().rename('n2')
    nd = h[h._has].groupby(['sic_division', 'cal_index']).cik.nunique().rename('nd')
    na = h[h._has].groupby('cal_index').cik.nunique().rename('na')
    h = h.join(n2, on=['sic_major_group', 'cal_index']).join(nd, on=['sic_division', 'cal_index']).join(na, on='cal_index')
    h['peer_level'] = np.where(h.n2 >= MIN_PEERS, 'sic2', np.where(h.nd >= MIN_PEERS, 'division', 'all'))
    h['peer_group_code'] = np.select([h.peer_level == 'sic2', h.peer_level == 'division'],
                                     [h.sic_major_group, h.sic_division], 'ALL')
    h['peer_group_name'] = np.select([h.peer_level == 'sic2', h.peer_level == 'division'],
                                     [h.sic_major_group_name, h.sic_division_name], 'All companies')
    h['peer_count'] = np.select([h.peer_level == 'sic2', h.peer_level == 'division'], [h.n2, h.nd], h.na)
    grp = h.groupby(['peer_level', 'peer_group_code', 'cal_index'])
    for r, pillar, d in RATIOS:
        rk = grp[r].rank(method='min')
        n = grp[r].transform('count')
        p = np.where(n > 1, (rk - 1) / (n - 1), 0.5)
        h[r + '_pctile'] = np.where(h[r].notna(), p, np.nan)
        h[r + '_score'] = 100 * (1 - h[r + '_pctile']) if d == 'lower' else 100 * h[r + '_pctile']
    for p in PILLARS:
        h[p + '_score'] = h[[r + '_score' for r, pl, _ in RATIOS if pl == p]].mean(axis=1)
    h['pillars_available'] = h[[p + '_score' for p in PILLARS]].notna().sum(axis=1)
    h['health_score'] = h[[p + '_score' for p in PILLARS]].mean(axis=1).where(h.pillars_available >= 3).round(2)
    h['health_band'] = pd.cut(h.health_score, [-0.1, 35, 65, 100.1], labels=['Weak', 'Moderate', 'Strong'],
                              right=False).astype(object)
    h = h.sort_values(['cik', 'cal_index'])
    g = h.groupby('cik')
    h['health_change_1q'] = (h.health_score - g.health_score.shift(1)).round(2)
    h['health_change_4q'] = (h.health_score - g.health_score.shift(4)).round(2)
    for p in PILLARS:
        h[p + '_change_4q'] = h[p + '_score'] - g[p + '_score'].shift(4)
    h['trend_label'] = np.select([h.health_change_4q.isna(), h.health_change_4q >= 10, h.health_change_4q <= -10],
                                 ['Not enough history', 'Improving', 'Declining'], 'Steady')
    h.loc[h.health_score.isna(), 'trend_label'] = None
    ch = h[[p + '_change_4q' for p in PILLARS]]
    idx = ch.abs().fillna(-1).values.argmax(axis=1)
    h['main_driver'] = [PILLAR_LABELS[PILLARS[i]] for i in idx]
    h['main_driver_change'] = ch.values[np.arange(len(h)), idx]
    h.loc[h.health_change_4q.isna(), ['main_driver', 'main_driver_change']] = None
    h['cal_year'], h['cal_quarter'] = h.cal_index // 4, h.cal_index % 4 + 1
    return h


def make_benchmarks(h):
    names = [r[0] for r in RATIOS]
    out = []
    for level, code_col, name_col in [('sic2', 'sic_major_group', 'sic_major_group_name'),
                                      ('division', 'sic_division', 'sic_division_name'), ('all', None, None)]:
        x = h.assign(_code=h[code_col] if code_col else 'ALL', _name=h[name_col] if name_col else 'All companies')
        long = x.melt(id_vars=['_code', '_name', 'cal_index', 'cal_label'], value_vars=names, var_name='ratio').dropna()
        b = long.groupby(['_code', '_name', 'cal_index', 'cal_label', 'ratio']).value.describe(
            percentiles=[0.1, 0.25, 0.5, 0.75, 0.9]).reset_index()
        out.append(pd.DataFrame(dict(peer_level=level, peer_group_code=b['_code'], peer_group_name=b['_name'],
                                     cal_index=b.cal_index, cal_label=b.cal_label, ratio=b.ratio, n=b['count'],
                                     p10=b['10%'], p25=b['25%'], p50=b['50%'], p75=b['75%'], p90=b['90%'],
                                     mean=b['mean'])))
    return pd.concat(out, ignore_index=True)


def make_filings(comp, fin):
    rows = []
    for c in comp.itertuples():
        last = fin[fin.cik == c.cik].iloc[-1]
        base = pd.Timestamp(last.period_end_date) + pd.Timedelta(days=int(RNG.integers(25, 45)))
        items = [(base, '10-Q', 'Quarterly report', 'Quarterly report')]
        for k in range(2):
            d, cat = EVENTS[int(RNG.integers(0, len(EVENTS) - (0 if RNG.random() < 0.15 else 1)))]
            items.append((base - pd.Timedelta(days=int(RNG.integers(5, 120))), '8-K', d, cat))
        items.sort(key=lambda t: t[0], reverse=True)
        for rank, (d, form, desc, cat) in enumerate(items, 1):
            rows.append(dict(cik=c.cik, accession_number='99%08d-26-%06d' % (int(c.cik[2:]), rank), form=form,
                             filing_date=d.date(), report_date=None, description=desc, filing_link=None,
                             source='sample', recent_rank=rank, event_category=cat,
                             needs_attention=cat == 'Financial problem',
                             attention_recent=cat == 'Financial problem'
                             and (pd.Timestamp.today() - d).days <= 90))
    return pd.DataFrame(rows)


def catalog():
    rows = [('health_score', 'Financial health score', 'health_score', None, 'higher', 'score 0-100',
             'mean of available pillar scores (at least 3 of 5)',
             'Overall financial health relative to industry peers in the same calendar quarter',
             'Relative, not absolute: 50 = middle of the peer group.')]
    for r, p, d in RATIOS:
        rows.append((r, r.replace('_', ' ').capitalize(), 'ratio', p, d, 'ratio', 'see platinum_01', '', ''))
    return pd.DataFrame(rows, columns=['name', 'display_name', 'kind', 'pillar', 'direction', 'unit', 'formula',
                                       'description', 'caveats'])


def write(df, name):
    d = os.path.join(OUT, name)
    os.makedirs(d, exist_ok=True)
    df.to_parquet(os.path.join(d, 'part-00000.parquet'), index=False)


def main():
    if os.path.isdir(OUT):
        shutil.rmtree(OUT)
    os.makedirs(OUT)
    comp = make_companies()
    fin = make_financials(comp)
    h = make_health(fin, comp)
    latest = (h[h.health_score.notna()].sort_values('cal_index').groupby('cik').tail(1)
              [['cik', 'cal_label', 'cal_index', 'health_score', 'health_band', 'trend_label', 'total_assets',
                'revenue_ttm']]
              .rename(columns=dict(cal_label='latest_cal_label', cal_index='latest_cal_index',
                                   health_score='latest_health_score', health_band='latest_band',
                                   trend_label='latest_trend', total_assets='latest_total_assets',
                                   revenue_ttm='latest_revenue_ttm')))
    span = fin.groupby('cik').agg(first_period_end=('period_end_date', 'min'), last_period_end=('period_end_date', 'max'),
                                  quarters_with_data=('cik', 'size')).reset_index()
    companies = comp.merge(span, on='cik').merge(latest, on='cik', how='left')
    write(companies, 'companies')
    write(h.drop(columns=[c for c in h.columns if c.startswith('_') or c in ('n2', 'nd', 'na')]), 'health')
    write(fin, 'financials')
    write(make_benchmarks(h), 'benchmarks')
    write(make_filings(comp, fin), 'recent_filings')
    write(catalog(), 'metric_catalog')
    write(pd.DataFrame(dict(table=['sample'], rows=[len(h)], built_at=[pd.Timestamp.now()], version=['demo'])),
          '_manifest')
    open(os.path.join(OUT, '_DEMO'), 'w').write('Fictional sample data. Not SEC data.\n')
    print('wrote', OUT, 'companies=%d health_rows=%d' % (len(companies), len(h)))


if __name__ == '__main__':
    main()
