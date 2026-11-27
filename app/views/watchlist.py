"""Watchlist (Ruby's idea): companies whose health score fell several quarters in a row, recent serious 8-Ks first."""
from html import escape

import pandas as pd
import streamlit as st

import data
import nav
import theme as T
from views.industries import level_picker, quarter_picker


def render():
    qs = data.quarters()
    if qs.empty:
        st.info('No scored quarters in the data yet.')
        return
    c1, c2, c3, c4 = st.columns([1.0, 1.0, 2.4, 1.2])
    q_label, cal_index = quarter_picker(c1, qs)
    falls = c2.selectbox('Fell at least', [2, 3, 4, 6, 8], index=1, format_func=lambda k: '%d quarters' % k,
                         key='wl_falls')
    level = data.keep('level', 'sic2')
    inds = data.industries(level, cal_index)
    options = ['ALL'] + list(inds['code'])
    names = dict(zip(inds['code'], inds['name']), ALL='All industries')
    code = c3.selectbox('Industry', options, format_func=names.get, key='wl_industry')
    only_8k = c4.toggle('Only with a recent serious 8-K', key='wl_8k')
    w = data.watchlist(cal_index, falls, *((level, code) if code != 'ALL' else (None, None)))
    if only_8k:
        w = w[w['serious_8k_recent'].fillna(False).astype(bool)]

    flagged = int(w['serious_8k_recent'].fillna(False).astype(bool).sum())
    st.markdown(T.hero('Watchlist · %s' % q_label, 'Companies losing ground quarter after quarter',
                       'Each company here saw its health score (relative to its industry peers) fall in every one of '
                       'at least %d consecutive quarters up to %s. Companies that also filed a serious 8-K recently '
                       '(bankruptcy, cybersecurity incident, delisting notice, non-reliance on earlier financials) '
                       'come first. A falling score is a reason to look closer, not a verdict.' % (falls, q_label),
                       chips=['%d companies' % len(w), '%d with a recent serious 8-K' % flagged, names[code]]),
                unsafe_allow_html=True)
    if w.empty:
        st.info('No company matches these filters.')
        return
    st.markdown(T.kpis([
        ('Companies', '{:,}'.format(len(w)), 'falling %d+ quarters in a row' % falls),
        ('Recent serious 8-K', '{:,}'.format(flagged), 'filed in the last 90 days'),
        ('Median drop', '%.0f pts' % w['total_change'].median(), 'over the falling streak'),
        ('Longest streak', '%d quarters' % w['quarters_falling'].max(), escape(str(
            w.sort_values('quarters_falling', ascending=False).iloc[0]['display_name']))[:40]),
        ('Now Weak (< 35)', '{:,}'.format(int((w['health_band'] == 'Weak').sum())), 'of the companies listed'),
    ]), unsafe_allow_html=True)

    st.caption('Select a row to open the company page.')
    view = w.assign(flag=w['serious_8k_recent'].map(lambda v: '! Yes' if (not pd.isna(v)) and bool(v) else ''),
                    since=w['from_label'])
    view = view[['flag', 'display_name', 'ticker', 'sic_major_group_name', 'quarters_falling', 'since', 'score_before',
                 'score_now', 'total_change', 'health_band', 'revenue_ttm', 'serious_8k_date']]
    ev = st.dataframe(view, hide_index=True, use_container_width=True, height=min(640, 38 + 35 * len(view)),
                      on_select='rerun', selection_mode='single-row', key='wl_table', column_config={
                          'flag': st.column_config.TextColumn('Serious 8-K', width='small'),
                          'display_name': st.column_config.TextColumn('Company', width='large'),
                          'ticker': st.column_config.TextColumn('Ticker', width='small'),
                          'sic_major_group_name': st.column_config.TextColumn('Industry group'),
                          'quarters_falling': st.column_config.NumberColumn('Quarters falling', format='%d'),
                          'since': st.column_config.TextColumn('Falling since'),
                          'score_before': st.column_config.NumberColumn('Score then', format='%.0f'),
                          'score_now': st.column_config.ProgressColumn('Score now', min_value=0, max_value=100,
                                                                       format='%.0f'),
                          'total_change': st.column_config.NumberColumn('Change', format='%+.0f'),
                          'health_band': st.column_config.TextColumn('Band'),
                          'revenue_ttm': st.column_config.NumberColumn('Revenue (TTM)', format='compact'),
                          'serious_8k_date': st.column_config.DateColumn('8-K filed')})
    rows = ev.selection.rows if ev is not None and hasattr(ev, 'selection') else []
    if rows:
        st.session_state['company_cik'] = w.iloc[rows[0]]['cik']
        st.switch_page(nav.PAGES['company'])
    st.caption('"Falling" = the score dropped from one quarter to the next, every quarter, with no gap in the data. '
               'The serious-8-K flag is Ruby\'s attention_recent (refreshed every weekday morning).')
