"""SEC filings feed for one industry: what kinds of events companies reported recently, and which need attention."""
import datetime as dt
from html import escape

import pandas as pd
import streamlit as st

import charts
import data
import nav
import theme as T


def render():
    qs = data.quarters()
    if qs.empty or not data.has('recent_filings'):
        st.info('No filings in the extract.')
        return
    cal_index = int(qs['cal_index'].iloc[data.default_quarter_position(qs)])
    c1, c2, c3 = st.columns([1.5, 2.7, 1.2])
    level = c1.selectbox('Industry level', list(data.LEVELS), format_func=data.LEVELS.get, key='fl_level',
                         index=list(data.LEVELS).index(data.keep('level', 'sic2')))
    inds = data.industries(level, cal_index)
    options = list(inds['code'])
    names = dict(zip(inds['code'], inds['name']))
    default = data.keep('industry')
    code = c2.selectbox('Industry', options, format_func=names.get,
                        index=options.index(default) if default in options else 0, key='fl_industry')
    window = c3.selectbox('Filed within', ['Since yesterday', '7 days', '30 days', '90 days', '12 months', 'Any time'],
                          index=3, help='"Since yesterday" = filed today or yesterday (SEC filing dates are days, not '
                                        'times). The live poller checks the SEC feed every 10 minutes on weekdays, and '
                                        'the dashboard picks up new filings each morning.')
    f = data.industry_filings(level, code, 5000)
    if f.empty:
        st.info('No filings for this industry.')
        return
    f['filing_date'] = pd.to_datetime(f['filing_date']).dt.date
    days = {'Since yesterday': 1, '7 days': 7, '30 days': 30, '90 days': 90, '12 months': 365}.get(window)
    today = dt.date.today()
    if days:
        f = f[f['filing_date'] >= today - dt.timedelta(days=days)]
    # Ruby's attention_recent (financial-problem 8-K filed within her 90-day window); older extracts lack it.
    if 'attention_recent' not in f.columns:
        f['attention_recent'] = False
    f['attention_recent'] = f['attention_recent'].fillna(False).astype(bool)
    attention = f[f['attention_recent']]

    st.markdown(T.hero('SEC filings · %s' % window, names[code].split(' · ', 1)[-1],
                       'Each company\'s newest 10-K, 10-Q and 8-K filings from the live SEC feed and the EDGAR snapshot. '
                       '8-K labels describe the kind of event (for example a leadership change), not what happened.',
                       chips=['%d filings' % len(f), '%d companies' % f['cik'].nunique(),
                              '%d need attention' % len(attention)]), unsafe_allow_html=True)
    st.markdown(T.kpis([
        ('Filings', '{:,}'.format(len(f)), 'in the selected window'),
        ('Annual reports (10-K)', '{:,}'.format(int(f['form'].str.startswith('10-K').sum())), None),
        ('Quarterly reports (10-Q)', '{:,}'.format(int(f['form'].str.startswith('10-Q').sum())), None),
        ('Event reports (8-K)', '{:,}'.format(int(f['form'].str.startswith('8-K').sum())), None),
        ('Need attention', '{:,}'.format(len(attention)),
         'financial-problem 8-K in the last 90 days'),
        ('From the live poller', '{:,}'.format(int((f['source'] == 'live').sum()) if 'source' in f else 0),
         'picked up from the SEC feed as filed'),
    ]), unsafe_allow_html=True)
    if f.empty:
        st.info('No filings in this window.')
        return
    a, b = st.columns([1, 1.4])
    with a.container(border=True):
        st.plotly_chart(charts.category_bars(f['event_category'].value_counts(), 'What was filed'),
                        use_container_width=True, config={'displayModeBar': False})
    with b.container(border=True):
        st.markdown('**Newest filings**')
        html = []
        for r in f.sort_values('filing_date', ascending=False).head(14).itertuples():
            flag = ' ' + T.pill('Needs attention', T.STATUS['critical'], '!') if r.attention_recent else ''
            link = ('<a href="%s" target="_blank">%s</a>' % (escape(r.filing_link), escape(r.form))
                    if isinstance(r.filing_link, str) and r.filing_link else '<b>%s</b>' % escape(r.form))
            html.append('<div class="filing"><span class="who">%s</span> · %s%s · %s%s<div>%s</div>%s'
                        '<div class="meta">Filed %s</div></div>' % (
                            escape(str(r.display_name)), link, T.live_badge(r), escape(str(r.event_category)), flag,
                            T.short_label(r.description), T.summary_html(r), r.filing_date))
        st.markdown(''.join(html), unsafe_allow_html=True)
    st.markdown(T.section('All filings in the window'), unsafe_allow_html=True)
    f = f.copy()
    if 'summary_text' in f.columns:   # Ruby's AI summary (only for status 'summarized'); older extracts lack it
        f['ai_summary'] = f['summary_text'].where(f.get('summary_status') == 'summarized')
    else:
        f['ai_summary'] = None
    f['via'] = f['source'].map({'live': 'Live poller'}).fillna('EDGAR snapshot') if 'source' in f else None
    view = f.sort_values('filing_date', ascending=False)[
        ['filing_date', 'display_name', 'ticker', 'form', 'via', 'event_category', 'attention_recent', 'description',
         'ai_summary', 'filing_link']]
    st.dataframe(view, hide_index=True, use_container_width=True, height=min(520, 38 + 35 * len(view)),
                 column_config={'filing_date': st.column_config.DateColumn('Filed'),
                                'display_name': st.column_config.TextColumn('Company', width='medium'),
                                'via': st.column_config.TextColumn('Source', width='small'),
                                'attention_recent': st.column_config.CheckboxColumn('Attention'),
                                'description': st.column_config.TextColumn('Description', width='large'),
                                'ai_summary': st.column_config.TextColumn('Summary (AI-generated)', width='large'),
                                'filing_link': st.column_config.LinkColumn('SEC page', display_text='Open')})
    st.caption('"Needs attention" = an 8-K in Ruby\'s "Financial problem" group (item 1.03 bankruptcy, 1.05 '
               'cybersecurity incident, 3.01 delisting notice, 4.02 earlier financials not reliable) filed within the '
               'last 90 days (her attention_recent flag). It flags the filing, not the company. 8-K summaries are '
               'AI-generated by Claude from the filing text (Ruby\'s summarize-8k job, refreshed each morning); '
               'check the SEC filing before relying on one. Filings not summarized yet show no summary.')
