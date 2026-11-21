"""Industry overview: who is strongest, weakest, improving and declining in one industry and quarter."""
import pandas as pd
import streamlit as st

import charts
import data
import nav
import theme as T

SIZES = {'All sizes': 0, 'Assets ≥ $10M': 1e7, 'Assets ≥ $100M': 1e8, 'Assets ≥ $1B': 1e9}
TREND_RATIOS = {'net_margin': ('Net margin', '.0%'), 'revenue_growth_yoy': ('Revenue growth (TTM, YoY)', '.0%'),
                'ocf_margin': ('Operating cash flow margin', '.0%'),
                'liabilities_to_assets': ('Liabilities / assets', '.0%'), 'roa': ('Return on assets', '.1%')}


def render():
    st.markdown('<div class="kicker">Industry overview</div>', unsafe_allow_html=True)
    st.title('Who is getting stronger, and who is getting weaker?')
    st.markdown('<div class="subtle">Every company is scored against peers in the same industry and calendar quarter. '
                '50 is the middle of the peer group.</div>', unsafe_allow_html=True)
    qs = data.quarters()
    if qs.empty:
        st.info('No scored quarters in the data yet.')
        return

    # ---- one filter row; everything below follows it
    c1, c2, c3, c4 = st.columns([1.5, 2.6, 0.9, 1.0])
    level = c1.selectbox('Compare within', list(data.LEVELS), format_func=data.LEVELS.get, key='ov_level')
    q_label = c3.selectbox('Quarter', list(qs['cal_label']), index=0, key='ov_quarter')
    cal_index = int(qs.loc[qs['cal_label'] == q_label, 'cal_index'].iloc[0])
    inds = data.industries(level, cal_index)
    if inds.empty:
        st.info('No industries with scored companies in %s.' % q_label)
        return
    options = list(inds['code'])
    labels = dict(zip(inds['code'], ['%s  (%d)' % (n, k) for n, k in zip(inds['name'], inds['companies'])]))
    default = st.session_state.get('ov_industry')
    code = c2.selectbox('Industry  (companies scored)', options, format_func=labels.get,
                        index=options.index(default) if default in options else 0)
    st.session_state['ov_industry'] = code
    size = c4.selectbox('Company size', list(SIZES), key='ov_size')
    df = data.industry_quarter(level, code, cal_index, SIZES[size])
    scored = df[df['health_score'].notna()]
    if scored.empty:
        st.info('No scored companies for this selection.')
        return

    # ---- KPI row
    n = len(scored)
    trend = scored['trend_label'].value_counts()
    k = st.columns(5)
    k[0].metric('Companies scored', '{:,}'.format(n), border=True)
    for col, lab in ((k[1], 'Improving'), (k[2], 'Declining')):
        col.metric('%s (1 yr)' % lab,'{:,}  ·  {:.0f}%'.format(trend.get(lab, 0), 100 * trend.get(lab, 0) / n),
                   border=True, help='Health score %s by 10+ points vs the same company four quarters earlier'
                                     % ('up' if lab == 'Improving' else 'down'))
    k[3].metric('Median growth',T.pct(scored['revenue_growth_yoy'].median()), border=True,
                help='Trailing-12-month revenue vs a year earlier, median company')
    k[4].metric('Median net margin', T.pct(scored['net_margin'].median()), border=True,
                help='Trailing-12-month net income / revenue, median company')

    # ---- band split + strongest / weakest
    with st.container(border=True):
        st.markdown('**How the %d scored companies split**' % n)
        st.plotly_chart(charts.segmented_band_bar(scored['health_band'].value_counts().to_dict()),
                        use_container_width=True, config={'displayModeBar': False})
    a, b = st.columns(2)
    top = scored.nlargest(10, 'health_score').assign(name=lambda d: d['display_name'].str.slice(0, 32))
    low = scored.nsmallest(10, 'health_score').assign(name=lambda d: d['display_name'].str.slice(0, 32))
    with a.container(border=True):
        st.plotly_chart(charts.ranked_bars(top, 'health_score', 'name', 'Strongest 10'), use_container_width=True,
                        config={'displayModeBar': False})
    with b.container(border=True):
        st.plotly_chart(charts.ranked_bars(low.sort_values('health_score'), 'health_score', 'name', 'Weakest 10'),
                        use_container_width=True, config={'displayModeBar': False})

    # ---- profitability vs growth, and the industry over time
    a, b = st.columns([1.15, 1])
    with a.container(border=True):
        fig, outside = charts.quadrant_scatter(scored, 'revenue_growth_yoy', 'net_margin', 'display_name',
                                               'Revenue growth', 'Net margin')
        st.plotly_chart(fig, use_container_width=True, config={'displayModeBar': False})
        if outside:
            st.caption('%d companies with extreme values sit outside the trimmed axes; they are in the table below.'
                       % outside)
    with b.container(border=True):
        ratio = st.selectbox('Industry trend', list(TREND_RATIOS), format_func=lambda r: TREND_RATIOS[r][0],
                             key='ov_trend_ratio', label_visibility='collapsed')
        tr = data.industry_trend(level, code, ratio, SIZES[size], cal_index - 4 * 6)
        if tr.empty:
            st.info('Not enough companies to draw a trend.')
        else:
            st.plotly_chart(charts.band_line(tr, 'cal_label', 'p50', 'p25', 'p75',
                                             '%s · median and middle half' % TREND_RATIOS[ratio][0],
                                             y_fmt=TREND_RATIOS[ratio][1]),
                            use_container_width=True, config={'displayModeBar': False})
            with st.expander('View data'):
                st.dataframe(tr, hide_index=True, use_container_width=True)

    # ---- full ranked table; select a row to open the company page
    st.markdown('#### All scored companies')
    st.caption('Select a row to open the company page.')
    table = scored.assign(
        rank=range(1, n + 1),
        trend=scored['trend_label'].map(lambda t: '%s %s' % (T.TREND_STYLE.get(t, ('', '•'))[1], t) if t else ''),
        band=scored['health_band'].map(lambda b_: '%s %s' % (T.BAND_STYLE.get(b_, ('', '○'))[1], b_) if b_ else ''),
    )
    cols = ['rank', 'display_name', 'ticker', 'health_score', 'band', 'trend', 'health_change_4q', 'revenue_ttm',
            'net_margin', 'revenue_growth_yoy', 'liabilities_to_assets', 'peer_count']
    view = table[cols].copy()
    for c in ['net_margin', 'revenue_growth_yoy', 'liabilities_to_assets']:
        view[c] = view[c] * 100
    ev = st.dataframe(
        view, hide_index=True, use_container_width=True, height=min(560, 38 + 35 * len(view)),
        on_select='rerun', selection_mode='single-row', key='ov_table',
        column_config={
            'rank': st.column_config.NumberColumn('#', width='small'),
            'display_name': st.column_config.TextColumn('Company', width='large'),
            'ticker': st.column_config.TextColumn('Ticker', width='small'),
            'health_score': st.column_config.ProgressColumn('Health score', min_value=0, max_value=100, format='%.0f'),
            'band': st.column_config.TextColumn('Band'), 'trend': st.column_config.TextColumn('Trend (vs year ago)'),
            'health_change_4q': st.column_config.NumberColumn('Change', format='%+.0f'),
            'revenue_ttm': st.column_config.NumberColumn('Revenue (TTM)', format='compact'),
            'net_margin': st.column_config.NumberColumn('Net margin', format='%.1f%%'),
            'revenue_growth_yoy': st.column_config.NumberColumn('Revenue growth', format='%+.1f%%'),
            'liabilities_to_assets': st.column_config.NumberColumn('Liabilities / assets', format='%.0f%%'),
            'peer_count': st.column_config.NumberColumn('Peers', width='small')})
    rows = ev.selection.rows if ev is not None and hasattr(ev, 'selection') else []
    if rows:
        st.session_state['company_cik'] = scored.iloc[rows[0]]['cik']
        st.switch_page(nav.PAGES['company'])
    st.caption('Peer level: %s. Scores use only values that passed the Silver quality policy (provisional, not '
               'audited). Not investment advice.' % ', '.join(
                   '%s (%d)' % (k_, v) for k_, v in scored['peer_level'].value_counts().items()))
