"""SEC Financial Health dashboard (Group 5, ADSP 31011). Misa's draft; the team will refine it.

Run from the repository root:
    pip install -r app/requirements.txt
    python app/make_demo_data.py            # optional: fictional sample data for a preview
    streamlit run app/streamlit_app.py
Real data: copy the extract written by code/serving_01_app_extract.py into app/data/app_v1 (see app/README.md).
"""
import os
import sys

import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import data  # noqa: E402
import nav  # noqa: E402
import theme as T  # noqa: E402
from views import company, compare, methodology, overview  # noqa: E402

st.set_page_config(page_title='SEC Financial Health', page_icon=':material/monitoring:', layout='wide')
st.markdown(T.CSS, unsafe_allow_html=True)

if data.data_dir() is None:
    st.title('SEC Financial Health')
    st.warning('No data found. Either copy the real extract into `app/data/app_v1` '
               '(`gcloud storage cp -r gs://sec-fin-lakehouse-g5-lake/lakehouse/serving/app_v1 app/data/`) or create '
               'the sample data with `python app/make_demo_data.py`.')
    st.stop()

nav.PAGES.update(
    overview=st.Page(overview.render, title='Industry overview', icon=':material/insights:', url_path='overview',
                     default=True),
    company=st.Page(company.render, title='Company', icon=':material/domain:', url_path='company'),
    compare=st.Page(compare.render, title='Compare', icon=':material/stacked_line_chart:', url_path='compare'),
    methodology=st.Page(methodology.render, title='Methodology', icon=':material/menu_book:', url_path='methodology'),
)
page = st.navigation(list(nav.PAGES.values()))

with st.sidebar:
    st.markdown('### SEC Financial Health')
    st.caption('Group 5 · ADSP 31011 Cloud Native Data Engineering')
    st.caption('Source: SEC Financial Statement Data Sets and EDGAR, via the team lakehouse (Bronze → Silver → Gold → '
               'Platinum). Scores are relative to industry peers and are not investment advice.')

if data.is_demo():
    st.markdown('<div class="banner"><b>Sample data</b> — fictional companies, generated to preview the layout. '
                'Real numbers appear once the Gold/Platinum extract is copied into <code>app/data/app_v1</code>.</div>',
                unsafe_allow_html=True)
page.run()
