"""Compare up to five companies on one measure over time (one axis, fixed color order = selection order)."""
import pandas as pd
import streamlit as st

import charts
import data
import theme as T

MEASURES = {
    'health_score': ('Health score', '.0f'), 'profitability_score': ('Profitability score', '.0f'),
    'cash_generation_score': ('Cash generation score', '.0f'), 'growth_score': ('Growth score', '.0f'),
    'solvency_score': ('Solvency score', '.0f'), 'earnings_quality_score': ('Earnings quality score', '.0f'),
    'net_margin': ('Net margin (TTM)', '.0%'), 'revenue_growth_yoy': ('Revenue growth (TTM, YoY)', '.0%'),
    'ocf_margin': ('Operating cash flow margin', '.0%'), 'liabilities_to_assets': ('Liabilities / assets', '.0%'),
    'roa': ('Return on assets', '.1%'), 'revenue_ttm': ('Revenue (TTM)', '$,.2s')}


def render():
    st.markdown(T.hero('Compare', 'Compare companies over time',
                       'Pick up to five companies and one measure. Each company keeps its color while you change the '
                       'selection.'), unsafe_allow_html=True)
    comp = data.companies()
    labels = dict(zip(comp['cik'], comp['label']))
    start = st.session_state.get('company_cik')
    default = ([start] if start in labels else []) + [c for c in comp['cik'].head(3) if c != start]
    c1, c2 = st.columns([3, 1.2])
    picks = c1.multiselect('Companies (up to 5)', list(comp['cik']), default=default[:3], max_selections=5,
                           format_func=labels.get)
    measure = c2.selectbox('Measure', list(MEASURES), format_func=lambda m: MEASURES[m][0])
    if not picks:
        st.info('Pick at least one company.')
        return
    s = data.compare_series(tuple(picks), measure)
    wide = s.pivot_table(index=['cal_index', 'cal_label'], columns='cik', values='value').reset_index()
    names = dict(zip(comp['cik'], comp['display_name']))
    series = [(c, names.get(c, c)) for c in picks if c in wide.columns]
    with st.container(border=True):
        fig = charts.multi_line(wide, 'cal_label', series, MEASURES[measure][0], y_fmt=MEASURES[measure][1])
        if measure.endswith('_score'):
            fig.update_yaxes(range=[0, 102])
        st.plotly_chart(fig, use_container_width=True, config={'displayModeBar': False})
        st.caption('Colors follow the order you picked the companies and stay with them when you change the selection.')
    with st.expander('View data'):
        st.dataframe(wide.rename(columns=names).drop(columns='cal_index'), hide_index=True, use_container_width=True)
    st.markdown(T.section('Latest scored quarter side by side'), unsafe_allow_html=True)
    rows = []
    for c in picks:
        h = data.company_health(c)
        h = h[h['health_score'].notna()]
        if h.empty:
            continue
        r = h.iloc[-1]
        rows.append({'Company': names.get(c, c), 'Quarter': r['cal_label'], 'Score': r['health_score'],
                     'Band': r['health_band'], 'Trend': r['trend_label'], 'Revenue (TTM)': r['revenue_ttm'],
                     'Net margin': 100 * r['net_margin'] if not T.is_missing(r['net_margin']) else None,
                     'Revenue growth': 100 * r['revenue_growth_yoy'] if not T.is_missing(r['revenue_growth_yoy']) else None,
                     'Liabilities / assets': 100 * r['liabilities_to_assets']
                     if not T.is_missing(r['liabilities_to_assets']) else None,
                     'Peer group': r['peer_group_name']})
    if rows:
        st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True, column_config={
            'Score': st.column_config.ProgressColumn(min_value=0, max_value=100, format='%.0f'),
            'Revenue (TTM)': st.column_config.NumberColumn(format='compact'),
            'Net margin': st.column_config.NumberColumn(format='%.1f%%'),
            'Revenue growth': st.column_config.NumberColumn(format='%+.1f%%'),
            'Liabilities / assets': st.column_config.NumberColumn(format='%.0f%%')})
