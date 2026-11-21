"""Compare up to five companies on one measure over time (one axis, fixed color order = selection order)."""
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
    st.markdown('<div class="kicker">Compare</div>', unsafe_allow_html=True)
    st.title('Compare companies over time')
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
