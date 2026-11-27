"""Landing page (industries first, agreed with Ruby and Ellena 2026-11-22): rank every industry for one quarter by its
companies' health, show the share improving and declining, and open an industry with one click."""
from html import escape

import pandas as pd
import streamlit as st

import charts
import data
import nav
import theme as T

SORTS = {'Median health score': ('median_score', False), 'Change since last quarter': ('change_1q', False),
         'Share improving': ('share_improving', False), 'Share declining': ('share_declining', False),
         'Companies scored': ('companies', False)}
GITHUB = 'https://github.com/RubyKang55/ADSP-31011-Group5-Final-Project/blob/main/docs/'


def quarter_picker(col, qs, key='quarter'):
    """Quarter selector shared by every page (the choice is kept when you switch pages)."""
    labels = list(qs['cal_label'])
    keep = data.keep(key)
    idx = labels.index(keep) if keep in labels else data.default_quarter_position(qs)
    label = col.selectbox('Quarter', labels, index=idx, key='w_' + key,
                          help='Defaults to the newest quarter with full coverage; the newest quarters fill in as '
                               'companies file.')
    data.remember(key, label)
    return label, int(qs.loc[qs['cal_label'] == label, 'cal_index'].iloc[0])


def level_picker(col, key='level'):
    opts = list(data.LEVELS)
    keep = data.keep(key, 'sic2')
    level = col.selectbox('Compare within', opts, index=opts.index(keep) if keep in opts else 0,
                          format_func=data.LEVELS.get, key='w_' + key)
    return data.remember(key, level)


def trust_panel(cal_index, q_label):
    """What the numbers rest on: coverage, freshness, the sec.gov hand-check and the automated checks."""
    m = data.manifest()
    mk = data.market_quarter(cal_index)
    hc = data.handcheck()
    built = str(m['built_at'].max())[:10] if not m.empty and 'built_at' in m else '—'
    feed = (str(m['recent_filing_built_at'].max())[:10] if not m.empty and 'recent_filing_built_at' in m
            and m['recent_filing_built_at'].notna().any() else '—')
    latest = data.q("SELECT max(period_end_date) AS d, count(DISTINCT cik) AS n FROM health "
                    "WHERE health_score IS NOT NULL").iloc[0]
    items = [('Companies scored · %s' % q_label, '{:,}'.format(int(mk['companies'])),
              '{:,} companies scored at least once since 2009'.format(int(latest['n']))),
             ('Data as of', str(pd.to_datetime(latest['d']).date()) if not T.is_missing(latest['d']) else '—',
              'latest quarter end in the data · extract built %s' % built),
             ('SEC filings feed', feed, 'refreshed each weekday morning (daily workflow)')]
    if hc:
        items.append(('Checked against sec.gov', '%d of %d' % (hc['matched'], hc['values']),
                      'values match, %d pilot companies (<a href="%s%s" target="_blank">list</a>)'
                      % (hc['companies'], GITHUB, hc['file'])))
    cells = ''.join('<div class="kpi"><div class="label">%s</div><div class="value">%s</div><div class="sub">%s</div>'
                    '</div>' % (escape(l), escape(v), s) for l, v, s in items)
    st.markdown('<div class="kicker" style="margin-top:4px">Can you trust these numbers?</div>'
                '<div class="kpis">%s</div>' % cells, unsafe_allow_html=True)
    st.caption('Gold, Platinum and the dashboard extract are published only when every automated check passes '
               '(row counts, keys, no lost or duplicated values). Values are provisional, from SEC filings, not audited.')


def render():
    qs = data.quarters()
    if qs.empty:
        st.info('No scored quarters in the data yet.')
        return
    c1, c2, c3, c4 = st.columns([1.5, 1.0, 1.0, 1.4])
    level = level_picker(c1)
    q_label, cal_index = quarter_picker(c2, qs)
    min_n = c3.selectbox('Min. companies', [5, 10, 20, 50], index=1, key='ind_min',
                         help='Hide industries with fewer scored companies (their medians jump around).')
    sort = c4.selectbox('Rank by', list(SORTS), key='ind_sort')
    rank = data.industry_ranking(level, cal_index, min_n)
    if rank.empty:
        st.info('No industries with at least %d scored companies in %s.' % (min_n, q_label))
        return
    col, asc = SORTS[sort]
    rank = rank.sort_values(col, ascending=asc, na_position='last').reset_index(drop=True)
    rank['industry'] = rank['name'].str.split(' · ', n=1).str[-1]
    mk = data.market_quarter(cal_index)
    watch = data.watchlist(cal_index, 3)

    st.markdown(T.hero('Industry overview · %s' % q_label, 'Which industries are getting financially stronger?',
                       'Every company is scored 0–100 against its industry peers in the same calendar quarter '
                       '(50 = middle of the pack). Industries are ranked by their companies. Select one to open it, '
                       'then click through to any company.',
                       chips=['%d industries' % len(rank), data.LEVELS[level], 'at least %d companies each' % min_n]),
                unsafe_allow_html=True)
    ch = None if T.is_missing(mk['prev_median']) else mk['median_score'] - mk['prev_median']
    st.markdown(T.kpis([
        ('Companies scored', '{:,}'.format(int(mk['companies'])), 'all industries, %s' % q_label),
        ('Median health score', '%.0f' % mk['median_score'],
         ('<span class="%s">%s %+.1f</span> vs last quarter' % ('up' if ch >= 0 else 'down', '▲' if ch >= 0 else '▼',
                                                                 ch)) if ch is not None else None),
        ('Improving (1 yr)', T.pct(mk['share_improving'], 0), 'of scored companies'),
        ('Declining (1 yr)', T.pct(mk['share_declining'], 0), 'of scored companies'),
        ('On the watchlist', '{:,}'.format(len(watch)), 'score fell 3+ quarters in a row'),
        ('Recent serious 8-K', '{:,}'.format(int(watch['serious_8k_recent'].fillna(False).sum())),
         'watchlist companies with one'),
    ]), unsafe_allow_html=True)

    with st.container(border=True):
        trust_panel(cal_index, q_label)

    # ---- the ranking: select a row to open the industry page
    st.markdown(T.section('Industries ranked by %s · %s' % (sort.lower(), q_label)), unsafe_allow_html=True)
    st.caption('Select a row to open that industry. Change = the industry\'s median score now minus last quarter. '
               'Improving / declining = companies whose score moved 10+ points over the last year.')
    view = rank[['industry', 'companies', 'median_score', 'change_1q', 'share_improving', 'share_declining',
                 'share_strong', 'share_weak']].copy()
    for c in ['share_improving', 'share_declining', 'share_strong', 'share_weak']:
        view[c] = view[c] * 100
    ev = st.dataframe(view, hide_index=True, use_container_width=True, height=min(560, 38 + 35 * len(view)),
                      on_select='rerun', selection_mode='single-row', key='ind_table', column_config={
                          'industry': st.column_config.TextColumn('Industry', width='large'),
                          'companies': st.column_config.NumberColumn('Companies', format='%d'),
                          'median_score': st.column_config.ProgressColumn('Median score', min_value=0, max_value=100,
                                                                          format='%.0f'),
                          'change_1q': st.column_config.NumberColumn('Change', format='%+.1f'),
                          'share_improving': st.column_config.NumberColumn('Improving', format='%.0f%%'),
                          'share_declining': st.column_config.NumberColumn('Declining', format='%.0f%%'),
                          'share_strong': st.column_config.NumberColumn('Strong', format='%.0f%%'),
                          'share_weak': st.column_config.NumberColumn('Weak', format='%.0f%%')})
    rows = ev.selection.rows if ev is not None and hasattr(ev, 'selection') else []
    if rows:
        data.remember('industry', rank.iloc[rows[0]]['code'])
        st.switch_page(nav.PAGES['industry'])

    a, b = st.columns([1.25, 1])
    with a.container(border=True):
        top = rank.sort_values('companies', ascending=False).head(15).copy()
        top = top.sort_values('share_improving', ascending=False)
        top['label'] = top['industry'].map(lambda s: s if len(s) <= 34 else s[:33] + '…')
        st.plotly_chart(charts.improving_declining(top, 'label', 'Improving vs declining · 15 largest industries'),
                        use_container_width=True, config={'displayModeBar': False})
        st.caption('Share of each industry\'s scored companies whose score rose (blue) or fell (red) 10+ points in '
                   'a year. The rest were steady.')
    with b.container(border=True):
        st.markdown('**Watchlist · scores falling 3+ quarters in a row**')
        if watch.empty:
            st.caption('No company has a falling streak ending in %s.' % q_label)
        else:
            html = []
            for r in watch.head(7).itertuples():
                flag = (' ' + T.pill('Recent serious 8-K', T.STATUS['critical'], '!')
                        if not pd.isna(r.serious_8k_recent) and bool(r.serious_8k_recent) else '')
                html.append('<div class="filing"><span class="who">%s</span>%s<div class="meta">Fell %d quarters '
                            'in a row: %.0f → %.0f · %s</div></div>'
                            % (escape(str(r.display_name)), flag, r.quarters_falling, r.score_before, r.score_now,
                               escape(str(r.sic_major_group_name or ''))))
            st.markdown(''.join(html), unsafe_allow_html=True)
            st.page_link(nav.PAGES['watchlist'], label='Open the full watchlist (%d companies)' % len(watch),
                         icon=':material/arrow_forward:')
        st.write('')
        st.markdown('**Ask a question in plain English**')
        st.caption('For example: "Which industry groups had the most companies improving in CY2025 Q4?" Snowflake\'s '
                   'Cortex Analyst answers from our semantic view (the same one Claude uses over MCP).')
        st.page_link(nav.PAGES['ask'], label='Ask a question', icon=':material/forum:')
