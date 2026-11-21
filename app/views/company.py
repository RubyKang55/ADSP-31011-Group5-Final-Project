"""Company page: health score and trend, the pillars behind it, financial trends, peer comparison, recent filings."""
import datetime as dt
from html import escape

import pandas as pd
import streamlit as st

import charts
import data
import theme as T

PILLARS = [('profitability', 'Profitability'), ('cash_generation', 'Cash generation'), ('growth', 'Growth'),
           ('solvency', 'Solvency'), ('earnings_quality', 'Earnings quality')]
PEER_RATIOS = [  # column, label, format, direction
    ('net_margin', 'Net margin (TTM)', 'pct', 'higher'), ('operating_margin', 'Operating margin (TTM)', 'pct', 'higher'),
    ('roa', 'Return on assets', 'pct', 'higher'), ('ocf_margin', 'Operating cash flow margin', 'pct', 'higher'),
    ('fcf_margin', 'Free cash flow margin', 'pct', 'higher'), ('revenue_growth_yoy', 'Revenue growth (YoY)', 'pct', 'higher'),
    ('liabilities_to_assets', 'Liabilities / assets', 'pct', 'lower'),
    ('ocf_to_liabilities', 'Cash flow / liabilities', 'pct', 'higher'),
    ('accruals_ratio', 'Accruals ratio', 'pct', 'lower')]


def _pick_company():
    comp = data.companies()
    ciks = list(comp['cik'])
    want = st.session_state.get('company_cik')
    idx = ciks.index(want) if want in ciks else 0
    cik = st.selectbox('Company', ciks, index=idx, format_func=dict(zip(comp['cik'], comp['label'])).get,
                       placeholder='Search by name, ticker or CIK')
    st.session_state['company_cik'] = cik
    return comp.set_index('cik').loc[cik], cik


def render():
    st.markdown('<div class="kicker">Company</div>', unsafe_allow_html=True)
    c, cik = _pick_company()
    hist = data.company_health(cik)
    fin = data.company_financials(cik)
    scored = hist[hist['health_score'].notna()]
    name = c['display_name'] or 'CIK ' + cik
    st.title(name)
    tags = [T.pill(c['ticker'], T.MUTED, '◆') if isinstance(c['ticker'], str) and c['ticker'] else '',
            T.pill('SIC %s · %s' % (c['sic_code'], (c['sic_description'] or '').title()), T.MUTED, '■'),
            T.pill('CIK %s' % cik, T.MUTED, '#')]
    st.markdown(' '.join(t for t in tags if t), unsafe_allow_html=True)
    if scored.empty:
        st.info('This company has financial data but no health score yet (a score needs at least 3 of the 5 pillars, '
                'which needs 4 consecutive publishable quarters).')
        _financial_trends(fin)
        return
    last = scored.iloc[-1]
    st.markdown('<div class="muted">Latest scored quarter %s (company fiscal %s, period ending %s). Compared with %d '
                'companies in <b>%s</b> (%s level).</div>' % (
                    last['cal_label'], last['fiscal_label'], pd.to_datetime(last['period_end_date']).date(),
                    last['peer_count'],
                    escape(str(last['peer_group_name'])), {'sic2': 'industry group', 'division': 'sector',
                                                           'all': 'all companies'}[last['peer_level']]),
                unsafe_allow_html=True)
    st.write('')

    # ---- hero + key figures
    left, right = st.columns([1, 2.2], gap='large')
    with left.container(border=True):
        st.markdown('<div class="kicker">Financial health score</div><div class="hero">%.0f</div>'
                    '<div class="hero-sub">out of 100 vs peers</div>' % last['health_score'], unsafe_allow_html=True)
        st.markdown(T.band_pill(last['health_band']) + ' ' + T.trend_pill(last['trend_label']), unsafe_allow_html=True)
        if not T.is_missing(last['health_change_4q']):
            drv = ''
            if isinstance(last['main_driver'], str):
                drv = ' Biggest move: <b>%s</b> (%+.0f).' % (escape(last['main_driver']), last['main_driver_change'])
            st.markdown('<div class="muted" style="margin-top:8px">%+.0f points vs a year ago.%s</div>'
                        % (last['health_change_4q'], drv), unsafe_allow_html=True)
    with right:
        ya = scored[scored['cal_index'] == last['cal_index'] - 4]
        ya = ya.iloc[0] if len(ya) else None
        r1 = st.columns(3)
        r2 = st.columns(3)
        rev_delta = None if ya is None or T.is_missing(ya['revenue_ttm']) or not ya['revenue_ttm'] else \
            last['revenue_ttm'] / ya['revenue_ttm'] - 1
        r1[0].metric('Revenue (TTM)', T.money(last['revenue_ttm']),
                     None if rev_delta is None else T.pct(rev_delta, signed=True) + ' vs year ago', border=True)
        nm_d = None if ya is None or T.is_missing(ya['net_margin']) or T.is_missing(last['net_margin']) else \
            '%+.1f pts vs year ago' % (100 * (last['net_margin'] - ya['net_margin']))
        r1[1].metric('Net margin (TTM)', T.pct(last['net_margin']), nm_d, border=True)
        r1[2].metric('Free cash flow (TTM)', T.money(last['free_cash_flow_ttm']), border=True)
        la_d = None if ya is None or T.is_missing(ya['liabilities_to_assets']) or T.is_missing(
            last['liabilities_to_assets']) else '%+.1f pts' % (100 * (last['liabilities_to_assets'] -
                                                                       ya['liabilities_to_assets']))
        r2[0].metric('Liabilities / assets', T.pct(last['liabilities_to_assets'], 0), la_d, delta_color='inverse',
                     border=True)
        r2[1].metric('Return on assets', T.pct(last['roa']), border=True)
        r2[2].metric('Total assets', T.money(last['total_assets']), border=True)

    # ---- score over time + pillars
    a, b = st.columns([1.35, 1])
    with a.container(border=True):
        st.plotly_chart(charts.score_line(scored, 'cal_label', 'health_score', 'Health score over time'),
                        use_container_width=True, config={'displayModeBar': False})
        with st.expander('View data'):
            st.dataframe(scored[['cal_label', 'fiscal_label', 'health_score', 'health_band', 'trend_label',
                                 'peer_count', 'peer_group_name']], hide_index=True, use_container_width=True)
    with b.container(border=True):
        now = [last[p + '_score'] for p, _ in PILLARS]
        before = [None if ya is None else ya[p + '_score'] for p, _ in PILLARS]
        st.plotly_chart(charts.pillar_meters(now, before, [l for _, l in PILLARS]), use_container_width=True,
                        config={'displayModeBar': False})
        st.caption('Each pillar = average peer percentile of its ratios (0 = weakest in the peer group, 100 = strongest).')

    _financial_trends(fin)
    _peer_table(last)
    _filings(cik)
    with st.expander('About these numbers'):
        st.markdown(
            '- Values come from SEC Financial Statement Data Sets through the Silver quality policy; values withheld '
            'for review are never used. %d of the latest quarter\'s metrics were derived from year-to-date figures.\n'
            '- Trailing-twelve-month (TTM) figures need 4 consecutive publishable quarters.\n'
            '- Latest source filing: `%s`.\n'
            '- Scores are relative to peers, not credit ratings, and not investment advice.'
            % (0 if T.is_missing(last['metrics_ytd_derived']) else int(last['metrics_ytd_derived']),
               last['latest_source_accession']))


def _financial_trends(fin):
    if fin.empty:
        return
    st.markdown('#### Financial trends')
    f = fin.copy()
    f['period'] = pd.to_datetime(f['period_end_date'])
    a, b = st.columns(2)
    with a.container(border=True):
        st.plotly_chart(charts.multi_line(f, 'period', [('revenue_ttm', 'Revenue')], 'Revenue · trailing 12 months'),
                        use_container_width=True, config={'displayModeBar': False})
    with b.container(border=True):
        st.plotly_chart(charts.multi_line(f, 'period', [('net_income_ttm', 'Net income')],
                                          'Net income · trailing 12 months', zero_line=True),
                        use_container_width=True, config={'displayModeBar': False})
    a, b = st.columns(2)
    with a.container(border=True):
        st.plotly_chart(charts.multi_line(f, 'period', [('operating_cash_flow_ttm', 'Operating cash flow'),
                                                        ('free_cash_flow_ttm', 'Free cash flow')],
                                          'Cash flow · trailing 12 months', zero_line=True),
                        use_container_width=True, config={'displayModeBar': False})
    with b.container(border=True):
        st.plotly_chart(charts.multi_line(f, 'period', [('total_assets', 'Assets'), ('total_liabilities', 'Liabilities'),
                                                        ('stockholders_equity', 'Equity')],
                                          'Balance sheet · end of quarter', zero_line=True),
                        use_container_width=True, config={'displayModeBar': False})
    with st.expander('View quarterly data'):
        show = f[['fiscal_label', 'period_end_date', 'revenue', 'net_income', 'operating_cash_flow',
                  'capital_expenditures', 'total_assets', 'total_liabilities', 'stockholders_equity', 'revenue_ttm',
                  'net_income_ttm', 'metrics_reported']].iloc[::-1]
        st.dataframe(show, hide_index=True, use_container_width=True,
                     column_config={c: st.column_config.NumberColumn(format='compact') for c in show.columns[2:-1]})


def _peer_table(last):
    st.markdown('#### Compared with peers · %s' % last['cal_label'])
    med = data.peer_medians(last['peer_level'], last['peer_group_code'], int(last['cal_index']))
    med = med.set_index('ratio') if not med.empty else pd.DataFrame()
    rows = []
    for col, label, _, direction in PEER_RATIOS:
        v, p = last.get(col), last.get(col + '_pctile')
        if T.is_missing(v):
            continue
        better = None if T.is_missing(p) else (p if direction == 'higher' else 1 - p)
        rows.append(dict(Measure=label, Company=100 * v,
                         **{'Peer median': None if col not in med.index else 100 * med.loc[col, 'p50']},
                         **{'Better than peers': None if better is None else 100 * better},
                         Direction='higher is better' if direction == 'higher' else 'lower is better'))
    if not rows:
        st.caption('No ratios available for this quarter.')
        return
    st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True, column_config={
        'Company': st.column_config.NumberColumn(format='%.1f%%'),
        'Peer median': st.column_config.NumberColumn(format='%.1f%%'),
        'Better than peers': st.column_config.ProgressColumn('Better than % of peers', min_value=0, max_value=100,
                                                             format='%.0f%%')})


def _filings(cik):
    f = data.company_filings(cik)
    st.markdown('#### Recent SEC filings')
    if f.empty:
        st.caption('No recent filings in the extract.')
        return
    today = dt.date.today()
    html = []
    for r in f.itertuples():
        when = pd.to_datetime(r.filing_date).date() if not T.is_missing(r.filing_date) else None
        flag = ''
        if bool(r.needs_attention) and when and (today - when).days <= 365:
            flag = ' ' + T.pill('Needs attention', T.STATUS['critical'], '!')
        link = ('<a href="%s" target="_blank">%s</a>' % (escape(r.filing_link), escape(r.form))
                if isinstance(r.filing_link, str) and r.filing_link else '<b>%s</b>' % escape(r.form))
        html.append('<div class="filing">%s · %s%s<div>%s</div><div class="meta">%s</div></div>' % (
            link, escape(str(r.event_category)), flag, escape(str(r.description or '')),
            'Filed %s' % when if when else ''))
    with st.container(border=True):
        st.markdown(''.join(html), unsafe_allow_html=True)
    st.caption('From the live SEC feed and the EDGAR snapshot (Ruby\'s recent filings table). Labels describe the kind '
               'of event, not what happened. The attention flag shows only for filings in the last 12 months.')
