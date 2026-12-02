"""Industry page: who is strongest, weakest, improving and declining in one industry and quarter, how the scores
spread, and how the industry's medians moved since 2009 (opened from the industry ranking)."""
from html import escape

import pandas as pd
import streamlit as st

import charts
import data
import nav
import theme as T
from views.industries import level_picker, quarter_picker

SIZES = {'All sizes': 0, 'Assets ≥ $10M': 1e7, 'Assets ≥ $100M': 1e8, 'Assets ≥ $1B': 1e9}
# Ruby's four industry trends: growth, margins, leverage, cash flow quality (column, title, format).
LONG_TRENDS = [('revenue_growth_yoy', 'Growth · median revenue growth (TTM, YoY)', '.0%'),
               ('net_margin', 'Margins · median net margin (TTM)', '.0%'),
               ('liabilities_to_assets', 'Leverage · median liabilities / assets', '.0%'),
               ('accruals_ratio', 'Cash flow quality · median accruals ratio (lower = better)', '.1%')]
PILLARS = [('profitability_score', 'Profitability'), ('cash_generation_score', 'Cash'), ('growth_score', 'Growth'),
           ('solvency_score', 'Solvency'), ('earnings_quality_score', 'Earnings quality')]
BENCH = [('net_margin', 'Net margin (TTM)', 'higher'), ('operating_margin', 'Operating margin (TTM)', 'higher'),
         ('roa', 'Return on assets', 'higher'), ('ocf_margin', 'Operating cash flow margin', 'higher'),
         ('fcf_margin', 'Free cash flow margin', 'higher'), ('revenue_growth_yoy', 'Revenue growth (YoY)', 'higher'),
         ('liabilities_to_assets', 'Liabilities / assets', 'lower'), ('accruals_ratio', 'Accruals ratio', 'lower')]


def _short(s, n=30):
    s = str(s or '')
    return s if len(s) <= n else s[:n - 1] + '…'


def _recent_flag(r):
    """Ruby's attention_recent: a "Financial problem" 8-K filed within her recent window (90 days)."""
    v = getattr(r, 'attention_recent', None)
    return v is not None and not pd.isna(v) and bool(v)


def render():
    qs = data.quarters()
    if qs.empty:
        st.info('No scored quarters in the data yet.')
        return

    # ---- one filter row; everything below follows it
    st.page_link(nav.PAGES['industries'], label='All industries', icon=':material/arrow_back:')
    c1, c2, c3, c4 = st.columns([1.5, 2.7, 0.9, 1.0])
    level = level_picker(c1)
    q_label, cal_index = quarter_picker(c3, qs)
    inds = data.industries(level, cal_index)
    if inds.empty:
        st.info('No industries with scored companies in %s.' % q_label)
        return
    options = list(inds['code'])
    labels = dict(zip(inds['code'], ['%s  (%d)' % (n, k) for n, k in zip(inds['name'], inds['companies'])]))
    default = data.keep('industry')
    code = c2.selectbox('Industry  (companies scored)', options, format_func=labels.get,
                        index=options.index(default) if default in options else 0, key='w_industry')
    data.remember('industry', code)
    st.session_state['ov_industry'], st.session_state['ov_level'] = code, level   # filings page reads these
    size = c4.selectbox('Company size', list(SIZES), key='ov_size')
    df = data.industry_quarter(level, code, cal_index, SIZES[size])
    scored = df[df['health_score'].notna()].copy()
    if scored.empty:
        st.info('No scored companies for this selection.')
        return
    scored['name'] = scored['display_name'].map(_short)
    ind_name = labels[code].rsplit('  (', 1)[0].split(' · ', 1)[-1]

    n = len(scored)
    trend = scored['trend_label'].value_counts()
    band = scored['health_band'].value_counts()
    st.markdown(T.hero('Industry · %s' % q_label, ind_name.title() if ind_name.isupper() else ind_name,
                       'Which companies in this industry are getting financially stronger or weaker? Every company is '
                       'scored 0–100 against its industry peers in the same calendar quarter (50 = middle of the pack).',
                       chips=['%d companies scored' % n, data.LEVELS[level], size,
                              'Peer level: ' + ', '.join(sorted(scored['peer_level'].unique()))]),
                unsafe_allow_html=True)

    # ---- KPI strip
    st.markdown(T.kpis([
        ('Companies scored', '{:,}'.format(n), '%d strong · %d weak' % (band.get('Strong', 0), band.get('Weak', 0))),
        ('Improving (1 yr)', '{:,}'.format(trend.get('Improving', 0)),
         '%.0f%% of scored companies' % (100 * trend.get('Improving', 0) / n)),
        ('Declining (1 yr)', '{:,}'.format(trend.get('Declining', 0)),
         '%.0f%% of scored companies' % (100 * trend.get('Declining', 0) / n)),
        ('Median revenue growth', T.pct(scored['revenue_growth_yoy'].median()), 'trailing 12 months vs a year ago'),
        ('Median net margin', T.pct(scored['net_margin'].median()), 'trailing 12 months'),
        ('Industry revenue (TTM)', T.money(scored['revenue_ttm'].sum()), 'sum over scored companies'),
    ]), unsafe_allow_html=True)

    # ---- band split + movers
    a, b = st.columns([1, 1.25])
    with a.container(border=True):
        st.markdown('**How the %d scored companies split**' % n)
        st.plotly_chart(charts.segmented_band_bar(band.to_dict()), use_container_width=True,
                        config={'displayModeBar': False})
        strong = scored.nlargest(1, 'health_score').iloc[0]
        weak = scored.nsmallest(1, 'health_score').iloc[0]
        st.markdown('<div class="subtle">Highest score: <b>%s</b> (%.0f). Lowest: <b>%s</b> (%.0f). '
                    'Median company score: %.0f.</div>' % (escape(strong['display_name']), strong['health_score'],
                                                           escape(weak['display_name']), weak['health_score'],
                                                           scored['health_score'].median()), unsafe_allow_html=True)
        st.write('')
        st.plotly_chart(charts.ranked_bars(scored.nlargest(8, 'health_score'), 'health_score', 'name',
                                           'Strongest 8'), use_container_width=True, config={'displayModeBar': False})
    with b.container(border=True):
        mv = scored.dropna(subset=['health_change_4q'])
        if mv.empty:
            st.info('Not enough history for year-over-year changes in this quarter.')
        else:
            moves = pd.concat([mv.nlargest(6, 'health_change_4q'), mv.nsmallest(6, 'health_change_4q')])
            moves = moves.drop_duplicates('cik').sort_values('health_change_4q', ascending=False)
            st.plotly_chart(charts.movers(moves, 'health_change_4q', 'name',
                                          'Biggest movers · score change vs a year ago'),
                            use_container_width=True, config={'displayModeBar': False})
            drv = mv.dropna(subset=['main_driver'])
            if len(drv):
                top = drv['main_driver'].value_counts()
                st.caption('Most common main driver of the change: %s (%d companies).' % (top.index[0], top.iloc[0]))
        st.plotly_chart(charts.ranked_bars(scored.nsmallest(8, 'health_score').sort_values('health_score'),
                                           'health_score', 'name', 'Weakest 8', color='#73b0e3'),
                        use_container_width=True, config={'displayModeBar': False})

    # ---- pillar heatmap
    st.markdown(T.section('What drives the scores · pillar scores of the top 20 companies by revenue'),
                unsafe_allow_html=True)
    with st.container(border=True):
        top20 = scored.nlargest(20, 'revenue_ttm') if scored['revenue_ttm'].notna().any() else scored.head(20)
        top20 = top20.sort_values('health_score', ascending=False)
        top20['label'] = top20.apply(lambda r: '%s · %.0f' % (_short(r['display_name'], 28), r['health_score']), axis=1)
        st.plotly_chart(charts.pillar_heatmap(top20, 'label', PILLARS, 'Peer percentile score by pillar (0–100)'),
                        use_container_width=True, config={'displayModeBar': False})
        st.caption('Darker blue = stronger than peers on that pillar. The number after each name is the overall score.')

    # ---- score distribution and this industry's watchlist
    a, b = st.columns([1, 1])
    with a.container(border=True):
        st.plotly_chart(charts.score_histogram(scored['health_score'], 'How the %d scores spread out' % n),
                        use_container_width=True, config={'displayModeBar': False})
        st.caption('Red = Weak (< 35), amber = Moderate, green = Strong (≥ 65). Dotted line = industry median.')
    with b.container(border=True):
        w = data.watchlist(cal_index, 3, level, code)
        st.markdown('**Watchlist in this industry · score fell 3+ quarters in a row**')
        if w.empty:
            st.caption('No company in this industry has a falling streak ending in %s.' % q_label)
        else:
            wv = w[['display_name', 'quarters_falling', 'score_before', 'score_now', 'serious_8k_recent']].head(12)
            wv = wv.assign(serious_8k_recent=wv['serious_8k_recent'].map(
                lambda v: '! Yes' if (not pd.isna(v)) and bool(v) else ''))
            st.dataframe(wv, hide_index=True, use_container_width=True, column_config={
                'display_name': st.column_config.TextColumn('Company', width='large'),
                'quarters_falling': st.column_config.NumberColumn('Quarters falling', format='%d'),
                'score_before': st.column_config.NumberColumn('Score before', format='%.0f'),
                'score_now': st.column_config.NumberColumn('Now', format='%.0f'),
                'serious_8k_recent': st.column_config.TextColumn('Recent serious 8-K')})
            st.page_link(nav.PAGES['watchlist'], label='Full watchlist', icon=':material/arrow_forward:')

    # ---- profitability vs growth
    with st.container(border=True):
        fig, outside = charts.quadrant_scatter(scored, 'revenue_growth_yoy', 'net_margin', 'display_name',
                                               'Revenue growth', 'Net margin')
        st.plotly_chart(fig, use_container_width=True, config={'displayModeBar': False})
        if outside:
            st.caption('%d companies with extreme values sit outside the trimmed axes; they are in the table below.'
                       % outside)

    # ---- the industry's medians since 2009, with 2009, 2020 and 2022 marked
    st.markdown(T.section('Industry medians since 2009 · growth, margins, leverage, cash flow quality'),
                unsafe_allow_html=True)
    hist = data.industry_history(level, code, [r for r, _, _ in LONG_TRENDS])
    cols = st.columns(2)
    for i, (r, title, fmt) in enumerate(LONG_TRENDS):
        with cols[i % 2].container(border=True):
            if hist[r].notna().sum() < 4:
                st.caption('%s: not enough companies for a stable median.' % title)
                continue
            st.plotly_chart(charts.trend_with_events(hist, 'year', r, title, y_fmt=fmt),
                            use_container_width=True, config={'displayModeBar': False})
    st.caption('All companies in the industry, every quarter (the size filter does not apply here). A quarter is shown '
               'when at least 5 companies have the ratio. Shaded: 2009 financial crisis, 2020 COVID-19, 2022 inflation '
               'and rate hikes. Trailing-twelve-month ratios need a year of filings, so the lines start after 2009.')
    with st.expander('View data'):
        st.dataframe(hist.drop(columns=['year']), hide_index=True, use_container_width=True)

    # ---- industry vs market, and recent filings in the industry
    a, b = st.columns([1, 1])
    with a.container(border=True):
        st.markdown('**This industry vs all companies · %s**' % q_label)
        mk = data.market_medians(cal_index).set_index('ratio')
        rows = []
        for col, label, direction in BENCH:
            ind_med = scored[col].median()
            mkt = mk['market_median'].get(col) if col in mk.index else None
            if T.is_missing(ind_med) and T.is_missing(mkt):
                continue
            better = None if T.is_missing(ind_med) or T.is_missing(mkt) else (
                (ind_med >= mkt) if direction == 'higher' else (ind_med <= mkt))
            rows.append({'Measure': label, 'Industry median': None if T.is_missing(ind_med) else 100 * ind_med,
                         'All companies': None if T.is_missing(mkt) else 100 * mkt,
                         'Industry is': '' if better is None else ('▲ better' if better else '▼ weaker')})
        st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True, column_config={
            'Industry median': st.column_config.NumberColumn(format='%.1f%%'),
            'All companies': st.column_config.NumberColumn(format='%.1f%%')})
        st.caption('Medians of scored companies. "Better" follows each measure\'s direction (lower leverage is better).')
    with b.container(border=True):
        st.markdown('**Latest SEC filings in this industry**')
        f = data.industry_filings(level, code, 400)
        if f.empty:
            st.caption('No recent filings in the extract.')
        else:
            f = f.sort_values('filing_date', ascending=False).head(8)
            html = []
            for r in f.itertuples():
                when = pd.to_datetime(r.filing_date).date() if not T.is_missing(r.filing_date) else None
                flag = ' ' + T.pill('Needs attention', T.STATUS['critical'], '!') if _recent_flag(r) else ''
                link = ('<a href="%s" target="_blank">%s</a>' % (escape(r.filing_link), escape(r.form))
                        if isinstance(r.filing_link, str) and r.filing_link else '<b>%s</b>' % escape(r.form))
                html.append('<div class="filing"><span class="who">%s</span> · %s%s · %s%s%s<div class="meta">%s</div></div>'
                            % (escape(_short(r.display_name, 34)), link, T.live_badge(r), escape(str(r.event_category)), flag,
                               T.summary_html(r), 'Filed %s' % when if when else ''))
            st.markdown(''.join(html), unsafe_allow_html=True)
            st.page_link(nav.PAGES['filings'], label='See all filings for this industry', icon=':material/arrow_forward:')

    # ---- full ranked table; select a row to open the company page
    st.markdown(T.section('All scored companies'), unsafe_allow_html=True)
    st.caption('Select a row to open the company page.')
    table = scored.assign(
        rank=range(1, n + 1),
        trend=scored['trend_label'].map(lambda t: '%s %s' % (T.TREND_STYLE.get(t, ('', '•'))[1], t) if t else ''),
        band=scored['health_band'].map(lambda b_: '%s %s' % (T.BAND_STYLE.get(b_, ('', '○'))[1], b_) if b_ else ''))
    cols = ['rank', 'display_name', 'ticker', 'health_score', 'band', 'trend', 'health_change_4q', 'revenue_ttm',
            'net_margin', 'revenue_growth_yoy', 'liabilities_to_assets', 'main_driver', 'peer_count']
    view = table[cols].copy()
    for c in ['net_margin', 'revenue_growth_yoy', 'liabilities_to_assets']:
        view[c] = view[c] * 100
    ev = st.dataframe(
        view, hide_index=True, use_container_width=True, height=min(600, 38 + 35 * len(view)),
        on_select='rerun', selection_mode='single-row', key='ov_table',
        column_config={
            'rank': st.column_config.NumberColumn('#', width='small'),
            'display_name': st.column_config.TextColumn('Company', width='large'),
            'ticker': st.column_config.TextColumn('Ticker', width='small'),
            'health_score': st.column_config.ProgressColumn('Health score', min_value=0, max_value=100, format='%.0f'),
            'band': st.column_config.TextColumn('Band'), 'trend': st.column_config.TextColumn('Trend (1 yr)'),
            'health_change_4q': st.column_config.NumberColumn('Change', format='%+.0f'),
            'revenue_ttm': st.column_config.NumberColumn('Revenue (TTM)', format='compact'),
            'net_margin': st.column_config.NumberColumn('Net margin', format='%.1f%%'),
            'revenue_growth_yoy': st.column_config.NumberColumn('Revenue growth', format='%+.1f%%'),
            'liabilities_to_assets': st.column_config.NumberColumn('Liabilities / assets', format='%.0f%%'),
            'main_driver': st.column_config.TextColumn('Main driver'),
            'peer_count': st.column_config.NumberColumn('Peers', width='small')})
    rows = ev.selection.rows if ev is not None and hasattr(ev, 'selection') else []
    if rows:
        st.session_state['company_cik'] = scored.iloc[rows[0]]['cik']
        st.switch_page(nav.PAGES['company'])
