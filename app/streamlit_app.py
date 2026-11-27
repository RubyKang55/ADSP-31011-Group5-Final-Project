"""Financial Health Monitor (Group 5, ADSP 31011): Misa's dashboard on the team lakehouse (Gold + Platinum).

Run from the repository root:
    pip install -r app/requirements.txt
    streamlit run app/streamlit_app.py
Real data: copy the extract written by code/serving_01_app_extract.py into app/data/app_v1 (see README_GOLD_PLATINUM.md).
Without it, `python app/make_demo_data.py` creates FICTIONAL sample companies for a layout preview.
"""
import os
import sys

import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import data  # noqa: E402
import nav  # noqa: E402
import theme as T  # noqa: E402
from views import ask, company, compare, filings, industries, methodology, overview, watchlist  # noqa: E402

st.set_page_config(page_title='Financial Health Monitor', page_icon=':material/monitoring:', layout='wide')
st.markdown(T.CSS, unsafe_allow_html=True)

if data.data_dir() is None:
    st.title('Financial Health Monitor')
    st.warning('No data found. Copy the real extract into `app/data/app_v1` '
               '(`gcloud storage cp -r gs://sec-fin-lakehouse-g5-lake/lakehouse/serving/app_v1 app/data/`) or create '
               'the sample data with `python app/make_demo_data.py`.')
    st.stop()

# Industries first (agreed with Ruby and Ellena, 2026-11-22): industry ranking -> industry page -> company page.
nav.PAGES.update(
    industries=st.Page(industries.render, title='Industry overview', icon=':material/leaderboard:', default=True),
    industry=st.Page(overview.render, title='Industry page', icon=':material/insights:', url_path='industry'),
    company=st.Page(company.render, title='Company profile', icon=':material/domain:', url_path='company'),
    watchlist=st.Page(watchlist.render, title='Watchlist', icon=':material/trending_down:', url_path='watchlist'),
    compare=st.Page(compare.render, title='Compare companies', icon=':material/stacked_line_chart:', url_path='compare'),
    filings=st.Page(filings.render, title='SEC filings feed', icon=':material/description:', url_path='filings'),
    ask=st.Page(ask.render, title='Ask a question', icon=':material/forum:', url_path='ask'),
    methodology=st.Page(methodology.render, title='Methodology', icon=':material/menu_book:', url_path='methodology'),
)
page = st.navigation(list(nav.PAGES.values()))

with st.sidebar:
    st.markdown('<div style="font-size:1.25rem;font-weight:800;letter-spacing:-0.01em">Financial Health '
                'Monitor</div><div class="side-note">Public-company financial health vs industry peers, built on '
                'SEC EDGAR data</div>', unsafe_allow_html=True)
    st.write('')
    m = data.manifest()
    built = '' if m.empty or 'built_at' not in m else 'Data extract built %s UTC.<br>' % str(m['built_at'].max())[:16]
    if not m.empty and 'recent_filing_built_at' in m and m['recent_filing_built_at'].notna().any():
        built += 'SEC filings feed as of %s UTC (refreshed each weekday morning).<br>' % str(
            m['recent_filing_built_at'].max())[:16]
    st.markdown('<div class="side-note">%sGroup 5 · ADSP 31011 Cloud Native Data Engineering, UChicago.<br><br>'
                'Pipeline: SEC FSDS + EDGAR → Bronze → Silver → Gold → Platinum (PySpark on Dataproc, Delta Lake on '
                'Cloud Storage).<br><br>Student project, not affiliated with the U.S. Securities and Exchange '
                'Commission. Scores are relative to industry peers and are not investment advice.</div>' % built,
                unsafe_allow_html=True)

if data.is_demo():
    st.markdown('<div class="banner"><b>Sample data</b> — fictional companies generated to preview the layout. Real '
                'numbers appear once the Gold/Platinum extract is copied into <code>app/data/app_v1</code>.</div>',
                unsafe_allow_html=True)
page.run()
st.markdown('<div class="footnote">Source: SEC Financial Statement Data Sets and EDGAR (public data), processed by the '
            'Group 5 lakehouse. Values follow the documented Silver quality policy and are provisional, not audited. '
            'Not affiliated with the SEC. Not investment advice.</div>', unsafe_allow_html=True)
