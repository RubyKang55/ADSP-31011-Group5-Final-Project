"""Company page: score and trend, the pillars behind it, where it sits among peers, ratios vs peers over time,
financial trends, closest peers and recent SEC filings."""
import datetime as dt
from html import escape

import pandas as pd
import streamlit as st

import charts
import data
import nav
import theme as T

PILLARS = [('profitability', 'Profitability'), ('cash_generation', 'Cash generation'), ('growth', 'Growth'),
           ('solvency', 'Solvency'), ('earnings_quality', 'Earnings quality')]
PEER_RATIOS = [  # column, label, direction
    ('net_margin', 'Net margin (TTM)', 'higher'), ('operating_margin', 'Operating margin (TTM)', 'higher'),
    ('roa', 'Return on assets', 'higher'), ('ocf_margin', 'Operating cash flow margin', 'higher'),
    ('fcf_margin', 'Free cash flow margin', 'higher'), ('revenue_growth_yoy', 'Revenue growth (YoY)', 'higher'),
    ('liabilities_to_assets', 'Liabilities / assets', 'lower'), ('ocf_to_liabilities', 'Cash flow / liabilities', 'higher'),
    ('accruals_ratio', 'Accruals ratio', 'lower')]
VS_PEERS = [('net_margin', 'Net margin vs peers', '.0%'), ('revenue_growth_yoy', 'Revenue growth vs peers', '.0%'),
            ('ocf_margin', 'Operating cash flow margin vs peers', '.0%'),
            ('liabilities_to_assets', 'Liabilities / assets vs peers', '.0%')]
LEVEL_NAME = {'sic2': 'industry group', 'division': 'sector', 'all': 'all companies'}


def _pick_company():
    comp = data.companies()
    ciks = list(comp['cik'])
    want = st.session_state.get('company_cik')
    idx = ciks.index(want) if want in ciks else 0
    cik = st.selectbox('Find a company', ciks, index=idx, format_func=dict(zip(comp['cik'], comp['label'])).get,
                       placeholder='Search by name, ticker or CIK')
    st.session_state['company_cik'] = cik
    return comp.set_index('cik').loc[cik], cik


def render():
    c, cik = _pick_company()
    hist = data.company_health(cik)
    fin = data.company_financials(cik)
    scored = hist[hist['health_score'].notna()]
    name = c['display_name'] or 'CIK ' + cik
    sic = '%s · %s' % (c['sic_code'], str(c['sic_description'] or '').title())
    ticker = c['ticker'] if isinstance(c['ticker'], str) and c['ticker'] else None
    # Ruby's activity flag (recent_filing.is_active): is the company still filing with the SEC?
    active = c.get('is_active')
    last_filed = c.get('last_filing_date')
    activity = None
    if not (active is None or pd.isna(active)):
        activity = ('Active SEC filer' if bool(active) else 'No recent SEC filings') + (
            ' · last filed %s' % pd.to_datetime(last_filed).date() if not T.is_missing(last_filed) else '')
    if scored.empty:
        st.markdown(T.hero('Company profile', name, 'This company has financial data but no health score yet. A score '
                           'needs at least 3 of the 5 pillars, which takes 4 consecutive publishable quarters.',
                           chips=[ticker, 'SIC ' + sic, 'CIK ' + cik, activity]), unsafe_allow_html=True)
        _financial_trends(fin)
        return
    last = scored.iloc[-1]
    ya = scored[scored['cal_index'] == last['cal_index'] - 4]
    ya = ya.iloc[0] if len(ya) else None
    pe = pd.to_datetime(last['period_end_date']).date()
    st.markdown(T.hero(
        'Company profile · latest scored quarter %s' % last['cal_label'], name,
        'Compared with <b>%d</b> companies in <b>%s</b> (%s). Company fiscal quarter %s, period ending %s.' % (
            last['peer_count'], escape(str(last['peer_group_name'])), LEVEL_NAME[last['peer_level']],
            last['fiscal_label'], pe),
        chips=[ticker and 'Ticker ' + ticker, 'SIC ' + sic, 'CIK ' + cik,
               '%d quarters of data' % c['quarters_with_data'] if not T.is_missing(c.get('quarters_with_data')) else None,
               activity]),
        unsafe_allow_html=True)

    # ---- hero score + KPI tiles
    left, right = st.columns([1, 2.6], gap='medium')
    with left.container(border=True):
        st.markdown('<div class="kicker">Financial health score</div><div class="hero-score">%.0f</div>'
                    '<div class="hero-sub">out of 100 vs peers</div>' % last['health_score'], unsafe_allow_html=True)
        st.markdown(T.band_pill(last['health_band']) + ' ' + T.trend_pill(last['trend_label']), unsafe_allow_html=True)
        if not T.is_missing(last['health_change_4q']):
            drv = ''
            if isinstance(last['main_driver'], str):
                drv = '<br>Biggest move: <b>%s</b> (%+.0f).' % (escape(last['main_driver']), last['main_driver_change'])
            st.markdown('<div class="muted" style="margin-top:8px">%+.0f points vs a year ago.%s</div>'
                        % (last['health_change_4q'], drv), unsafe_allow_html=True)
    with right:
        def yoy(col, kind):
            if ya is None or T.is_missing(ya[col]) or T.is_missing(last[col]):
                return None
            if kind == 'growth':
                return None if not ya[col] else T.delta_html(last[col] / ya[col] - 1)
            return T.delta_html(last[col] - ya[col], fmt='pts', good_when_up=kind != 'lower')
        st.markdown(T.kpis([
            ('Revenue (TTM)', T.money(last['revenue_ttm']), yoy('revenue_ttm', 'growth')),
            ('Net income (TTM)', T.money(last['net_income_ttm']), None),
            ('Net margin', T.pct(last['net_margin']), yoy('net_margin', 'higher')),
            ('Free cash flow (TTM)', T.money(last['free_cash_flow_ttm']), None),
            ('Return on assets', T.pct(last['roa']), yoy('roa', 'higher')),
            ('Liabilities / assets', T.pct(last['liabilities_to_assets'], 0), yoy('liabilities_to_assets', 'lower')),
            ('Total assets', T.money(last['total_assets']), yoy('total_assets', 'growth')),
            ('Equity', T.money(last['stockholders_equity']), None),
        ]), unsafe_allow_html=True)

    # ---- score over time + pillars
    a, b = st.columns([1.35, 1])
    with a.container(border=True):
        st.plotly_chart(charts.score_line(scored, 'cal_label', 'health_score', 'Health score over time'),
                        use_container_width=True, config={'displayModeBar': False})
        with st.expander('View data'):
            st.dataframe(scored[['cal_label', 'fiscal_label', 'health_score', 'health_band', 'trend_label',
                                 'peer_count', 'peer_group_name']].iloc[::-1], hide_index=True, use_container_width=True)
    with b.container(border=True):
        now = [last[p + '_score'] for p, _ in PILLARS]
        before = [None if ya is None else ya[p + '_score'] for p, _ in PILLARS]
        st.plotly_chart(charts.pillar_meters(now, before, [l for _, l in PILLARS]), use_container_width=True,
                        config={'displayModeBar': False})
        st.caption('Each pillar = average peer percentile of its ratios (0 = weakest in the peer group, 100 = strongest).')

    # ---- where it sits among peers
    peers = data.peers_of(last['peer_level'], last['peer_group_code'], int(last['cal_index']))
    if len(peers) > 1:
        with st.container(border=True):
            st.plotly_chart(charts.peer_strip(peers['health_score'], peers['display_name'], name[:28],
                                              last['health_score'],
                                              'Where %s sits among its %d peers · %s' % (name[:40], len(peers),
                                                                                          last['cal_label'])),
                            use_container_width=True, config={'displayModeBar': False})
            rank = int((peers['health_score'] > last['health_score']).sum()) + 1
            st.caption('Rank %d of %d in %s. Each dot is one peer company; hover for names.'
                       % (rank, len(peers), last['peer_group_name']))

    # ---- ratios vs peer median over time
    st.markdown(T.section('Key ratios vs the peer-group median'), unsafe_allow_html=True)
    cols = st.columns(2)
    for i, (col, title, fmt) in enumerate(VS_PEERS):
        ps = data.peer_series(last['peer_level'], last['peer_group_code'], col)
        merged = scored[['cal_index', 'cal_label', col]].merge(ps[['cal_index', 'peer_median']], on='cal_index',
                                                               how='left')
        with cols[i % 2].container(border=True):
            if merged[col].notna().sum() < 2:
                st.caption('%s: not enough history.' % title)
                continue
            st.plotly_chart(charts.company_vs_peers(merged, 'cal_label', col, 'peer_median', title, y_fmt=fmt,
                                                    company_name=name[:24]),
                            use_container_width=True, config={'displayModeBar': False})
    st.caption('Peer median uses the same peer group as today\'s score. Lower is better for liabilities / assets.')

    _financial_trends(fin)
    a, b = st.columns([1.25, 1])
    with a:
        _peer_table(last)
    with b:
        _closest_peers(peers, cik, last)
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
    st.markdown(T.section('Financial trends'), unsafe_allow_html=True)
    f = fin.copy()
    f['period'] = pd.to_datetime(f['period_end_date'])
    a, b, c = st.columns(3)
    with a.container(border=True):
        st.plotly_chart(charts.multi_line(f, 'period', [('revenue_ttm', 'Revenue')], 'Revenue · trailing 12 months'),
                        use_container_width=True, config={'displayModeBar': False})
    with b.container(border=True):
        st.plotly_chart(charts.quarterly_bars(f, 'fiscal_label', 'revenue', 'Revenue · each quarter (last 12)'),
                        use_container_width=True, config={'displayModeBar': False})
    with c.container(border=True):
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
                     column_config={c_: st.column_config.NumberColumn(format='compact') for c_ in show.columns[2:-1]})


def _peer_table(last):
    st.markdown(T.section('Compared with peers · %s' % last['cal_label']), unsafe_allow_html=True)
    med = data.peer_medians(last['peer_level'], last['peer_group_code'], int(last['cal_index']))
    med = med.set_index('ratio') if not med.empty else pd.DataFrame()
    rows = []
    for col, label, direction in PEER_RATIOS:
        v, p = last.get(col), last.get(col + '_pctile')
        if T.is_missing(v):
            continue
        better = None if T.is_missing(p) else (p if direction == 'higher' else 1 - p)
        rows.append({'Measure': label, 'Company': 100 * v,
                     'Peer median': None if col not in med.index else 100 * med.loc[col, 'p50'],
                     'Better than peers': None if better is None else 100 * better,
                     'Better when': direction})
    if not rows:
        st.caption('No ratios available for this quarter.')
        return
    st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True, column_config={
        'Company': st.column_config.NumberColumn(format='%.1f%%'),
        'Peer median': st.column_config.NumberColumn(format='%.1f%%'),
        'Better than peers': st.column_config.ProgressColumn('Better than % of peers', min_value=0, max_value=100,
                                                             format='%.0f%%')})


def _closest_peers(peers, cik, last):
    st.markdown(T.section('Closest peers by size'), unsafe_allow_html=True)
    if len(peers) < 2 or T.is_missing(last['total_assets']):
        st.caption('Not enough peers to compare.')
        return
    p = peers.assign(_d=(peers['total_assets'].fillna(0) - last['total_assets']).abs()).sort_values('_d').head(8)
    p = p.assign(you=p['cik'] == cik)
    view = p[['display_name', 'health_score', 'health_band', 'trend_label', 'total_assets', 'net_margin']].copy()
    view['display_name'] = [('▶ ' if y else '') + n for n, y in zip(view['display_name'], p['you'])]
    view['net_margin'] = view['net_margin'] * 100
    ev = st.dataframe(view, hide_index=True, use_container_width=True, on_select='rerun', selection_mode='single-row',
                      key='closest_peers', column_config={
                          'display_name': st.column_config.TextColumn('Company'),
                          'health_score': st.column_config.ProgressColumn('Score', min_value=0, max_value=100,
                                                                          format='%.0f'),
                          'health_band': 'Band', 'trend_label': 'Trend',
                          'total_assets': st.column_config.NumberColumn('Assets', format='compact'),
                          'net_margin': st.column_config.NumberColumn('Net margin', format='%.1f%%')})
    rows = ev.selection.rows if ev is not None and hasattr(ev, 'selection') else []
    if rows and p.iloc[rows[0]]['cik'] != cik:
        st.session_state['company_cik'] = p.iloc[rows[0]]['cik']
        st.rerun()
    st.caption('Select a row to open that company. ▶ marks this company.')


def _filings(cik):
    f = data.company_filings(cik)
    st.markdown(T.section('Recent SEC filings'), unsafe_allow_html=True)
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
